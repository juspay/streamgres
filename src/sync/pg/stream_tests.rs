use super::*;
use crate::ivm::evaluate;
use crate::model::{ComparisonOperator, DbColumn, DbTable, Where};

/// `probe_t`, the table the session was recorded from.
fn catalog() -> Arc<Catalog> {
    Arc::new(Catalog::new(vec![DbTable::new(
        "probe_t",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("name", ValueType::String),
            DbColumn::new("points", ValueType::Int),
            DbColumn::new("flag", ValueType::Bool),
            DbColumn::new("d", ValueType::Date),
            DbColumn::new("ts", ValueType::Datetime),
            DbColumn::new("amount", ValueType::Float),
            DbColumn::new("tag", ValueType::String),
        ],
    )]))
}

/// A row message as the transport hands it over, from its recorded hex.
fn xlog(hex: &str) -> ReplicationEvent {
    let data: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).unwrap())
        .collect();
    ReplicationEvent::XLogData {
        wal_start: pgwire_replication::Lsn(0),
        wal_end: pgwire_replication::Lsn(0),
        server_time_micros: 0,
        data: Bytes::from(data),
    }
}

/// A transaction boundary as the transport decodes it.
fn begin() -> ReplicationEvent {
    ReplicationEvent::Begin {
        final_lsn: pgwire_replication::Lsn(0),
        xid: 0,
        commit_time_micros: 0,
    }
}

/// A commit whose record ends at `end`.
fn commit(end: &str) -> ReplicationEvent {
    ReplicationEvent::Commit {
        lsn: pgwire_replication::Lsn(0),
        end_lsn: pgwire_replication::Lsn(crate::sync::pg::lsn::Lsn::parse(end).unwrap().0),
        commit_time_micros: 0,
    }
}

/// A logical message some other writer emitted inside a transaction.
fn message(content: &str) -> ReplicationEvent {
    ReplicationEvent::Message {
        transactional: true,
        lsn: pgwire_replication::Lsn(0),
        prefix: "someone_else".to_owned(),
        content: Bytes::copy_from_slice(content.as_bytes()),
    }
}

/// A `ddlUpdate` as the schema-change end trigger writes it for `ALTER
/// TABLE`, on the prefix the feed under test listens on, with the
/// published tables `previous` before and `after` after the command.
fn ddl(previous: &str, after: &str) -> ReplicationEvent {
    ReplicationEvent::Message {
        transactional: true,
        lsn: pgwire_replication::Lsn(0x10),
        prefix: "streamgres/0/ddl".to_owned(),
        content: Bytes::from(format!(
            r#"{{"type":"ddlUpdate","version":1,"event":{{"tag":"ALTER TABLE"}},"context":{{"query":"alter table"}},"previousSchema":{{"tables":[{previous}],"indexes":[]}},"schema":{{"tables":[{after}],"indexes":[]}}}}"#
        )),
    }
}

/// One published table `public.<name>` of a message, keyed by `id`,
/// with `columns` as (name, `pg_type` name, default expression).
fn published(name: &str, columns: &[(&str, &str, Option<&str>)]) -> String {
    let columns: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(index, (column, data_type, dflt))| {
            let dflt = dflt.map_or_else(|| "null".to_owned(), |text| format!("\"{text}\""));
            format!(
                r#""{column}":{{"pos":{},"dataType":"{data_type}","pgTypeClass":"b","notNull":false,"dflt":{dflt}}}"#,
                index + 1
            )
        })
        .collect();
    format!(
        r#"{{"oid":7,"schema":"public","name":"{name}","replicaIdentity":"d","columns":{{{}}},"primaryKey":["id"],"publications":{{}}}}"#,
        columns.join(",")
    )
}

/// The `docs(id, title)` catalog the schema-change scenarios start
/// from, and the feed's source of changes.
fn docs() -> (Arc<Catalog>, DdlSource) {
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "docs",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("title", ValueType::String),
        ],
    )]));
    let source = DdlSource {
        prefix: "streamgres/0/ddl".to_owned(),
        schemas: vec!["public".to_owned()],
    };
    (catalog, source)
}

/// A column added grows the feed's catalog the moment its message is
/// absorbed: a row of the same transaction decoded before the message
/// is on the old layout, one after it carries the column on the
/// layout the change names, the transaction carries the change and
/// the catalog it makes, and a later transaction, carrying no change,
/// is decoded on the grown catalog.
#[test]
fn a_column_added_is_decoded_from_the_message_on() {
    let (catalog, source) = docs();
    let mut decoder = Decoder::with_ddl(catalog, source);
    let before = published("docs", &[("id", "int8", None), ("title", "text", None)]);
    let after = published(
        "docs",
        &[
            ("id", "int8", None),
            ("title", "text", None),
            ("owner", "text", Some("'nobody'::text")),
        ],
    );
    let events = vec![
        begin(),
        relation(7, "docs", &[("id", 20), ("title", 25)]),
        insert(7, &["1", "first"]),
        ddl(&before, &after),
        relation(7, "docs", &[("id", 20), ("title", 25), ("owner", 25)]),
        insert(7, &["2", "second", "meera"]),
        commit("0/10"),
        begin(),
        insert(7, &["3", "third", "arjun"]),
        commit("0/20"),
    ];
    let transactions: Vec<Transaction> = events
        .into_iter()
        .filter_map(|event| decoder.absorb(event).unwrap())
        .collect();
    assert_eq!(transactions.len(), 2, "{transactions:?}");

    let first = &transactions[0];
    assert_eq!(first.schema.len(), 1, "{:?}", first.schema);
    let SchemaChange::ColumnAdded {
        column,
        value,
        schema,
        ..
    } = &first.schema[0]
    else {
        panic!("{:?}", first.schema);
    };
    assert_eq!(column.name.as_str(), "owner");
    assert_eq!(*value, Value::from("nobody"));
    let grown = first
        .catalog
        .as_ref()
        .expect("the catalog the change makes");
    let widened = grown.table("docs").expect("docs");
    assert!(widened.column("owner").is_some());
    assert!(
        Arc::ptr_eq(schema, widened.row_schema()),
        "the change names the layout the new catalog's rows share"
    );
    let images: Vec<&DataFrameRow> = first
        .writes
        .iter()
        .filter_map(|write| write.new_row_image())
        .collect();
    assert_eq!(images.len(), 2);
    assert!(
        !images[0].data.contains_key("owner"),
        "decoded before the message, on the old layout: {:?}",
        images[0]
    );
    assert_eq!(images[1].data.get("owner"), Some(&Value::from("meera")));
    assert!(
        Arc::ptr_eq(images[1].data.schema(), schema),
        "decoded after the message, on the layout the change names"
    );

    let second = &transactions[1];
    assert!(second.schema.is_empty() && second.catalog.is_none());
    let late = second.writes[0].new_row_image().expect("an insert");
    assert_eq!(late.data.get("owner"), Some(&Value::from("arjun")));
    assert!(Arc::ptr_eq(decoder.catalog(), grown));
}

/// A message on another prefix is somebody else's; one on the feed's
/// prefix that removes a column the catalog carries is the error that
/// stops the feed, naming the change.
#[test]
fn a_change_the_server_cannot_follow_stops_the_feed() {
    let (catalog, source) = docs();
    let mut decoder = Decoder::with_ddl(catalog, source);
    assert!(decoder.absorb(begin()).unwrap().is_none());
    assert!(
        decoder.absorb(message("not even json")).unwrap().is_none(),
        "another prefix is not read"
    );
    let before = published("docs", &[("id", "int8", None), ("title", "text", None)]);
    let after = published("docs", &[("id", "int8", None)]);
    let error = decoder.absorb(ddl(&before, &after)).unwrap_err();
    assert!(error.0.contains("cannot follow"), "{error}");
    assert!(error.0.contains("`title`"), "{error}");
    assert!(error.0.contains("removed or renamed"), "{error}");
}

/// A keepalive saying the server has gone through its log up to `end`.
fn keepalive(end: &str) -> ReplicationEvent {
    ReplicationEvent::KeepAlive {
        wal_end: pgwire_replication::Lsn(crate::sync::pg::lsn::Lsn::parse(end).unwrap().0),
        reply_requested: false,
        server_time_micros: 0,
    }
}

/// A relation message for `public.<name>` with `columns` of the given
/// type OIDs, the first being the key.
fn relation(oid: i32, name: &str, columns: &[(&str, i32)]) -> ReplicationEvent {
    let mut data = vec![b'R'];
    data.extend_from_slice(&oid.to_be_bytes());
    data.extend_from_slice(b"public\0");
    data.extend_from_slice(name.as_bytes());
    data.push(0);
    data.push(b'd');
    data.extend_from_slice(&(columns.len() as i16).to_be_bytes());
    for (index, (column, type_oid)) in columns.iter().enumerate() {
        data.push(if index == 0 { 1 } else { 0 });
        data.extend_from_slice(column.as_bytes());
        data.push(0);
        data.extend_from_slice(&type_oid.to_be_bytes());
        data.extend_from_slice(&(-1i32).to_be_bytes());
    }
    raw(data)
}

/// An insert into relation `oid` of one row of text `values`.
fn insert(oid: i32, values: &[&str]) -> ReplicationEvent {
    let mut data = vec![b'I'];
    data.extend_from_slice(&oid.to_be_bytes());
    data.push(b'N');
    data.extend_from_slice(&(values.len() as i16).to_be_bytes());
    for value in values {
        data.push(b't');
        data.extend_from_slice(&(value.len() as i32).to_be_bytes());
        data.extend_from_slice(value.as_bytes());
    }
    raw(data)
}

/// A row message of `data`.
fn raw(data: Vec<u8>) -> ReplicationEvent {
    ReplicationEvent::XLogData {
        wal_start: pgwire_replication::Lsn(0),
        wal_end: pgwire_replication::Lsn(0),
        server_time_micros: 0,
        data: Bytes::from(data),
    }
}

/// The server is asked about the slot only once the feed has been
/// silent for [`SILENCE`], then every half of it while the silence
/// lasts, and hearing the feed starts the wait over.
#[test]
fn a_silent_feed_is_asked_about_at_intervals() {
    let mut watch = Watch::new();
    let start = watch.heard;
    assert!(!watch.due(start + SILENCE / 2), "heard recently enough");
    assert!(watch.due(start + SILENCE), "silent for the whole of it");
    assert!(
        !watch.due(start + SILENCE + SILENCE / 4),
        "asked a moment ago"
    );
    assert!(watch.due(start + SILENCE + SILENCE / 2), "and asked again");
    watch.heard();
    assert!(
        !watch.due(Instant::now() + SILENCE / 2),
        "heard: the wait starts over"
    );
}

/// The feed's position is the furthest a commit or a keepalive has
/// said, and never goes back: a keepalive moves it while nothing is
/// written, one that arrives inside a transaction names a location
/// below that transaction's commit, and an old one changes nothing.
#[test]
fn a_keepalive_moves_the_position_and_never_back() {
    let mut feed = Feed::new(catalog());
    assert_eq!(feed.progress(), Position(0));
    assert!(feed.absorb(keepalive("0/100")).unwrap().is_none());
    assert_eq!(
        feed.progress(),
        crate::sync::pg::lsn::parse("0/100").unwrap()
    );
    assert!(feed.absorb(begin()).unwrap().is_none());
    assert!(feed.absorb(keepalive("0/180")).unwrap().is_none());
    let committed = feed
        .absorb(commit("0/200"))
        .unwrap()
        .expect("a transaction");
    assert_eq!(committed.at, crate::sync::pg::lsn::parse("0/200").unwrap());
    assert!(committed.writes.is_empty());
    assert_eq!(
        feed.progress(),
        crate::sync::pg::lsn::parse("0/200").unwrap()
    );
    assert!(feed.absorb(keepalive("0/180")).unwrap().is_none());
    assert_eq!(
        feed.progress(),
        crate::sync::pg::lsn::parse("0/200").unwrap()
    );
    assert!(feed.absorb(keepalive("0/2A8")).unwrap().is_none());
    assert_eq!(
        feed.progress(),
        crate::sync::pg::lsn::parse("0/2A8").unwrap()
    );
}

/// A watching decoder accepts a table announced as it started, ignores schemas it does not watch, and stops on a changed or new table.
#[test]
fn a_watching_decoder_stops_on_a_changed_table_shape() {
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "docs",
        ["id"],
        vec![DbColumn::new("id", ValueType::Int)],
    )]));
    let shapes: crate::sync::pg::Shapes = [(
        ("public".to_owned(), "docs".to_owned()),
        vec![("id".to_owned(), 20), ("body".to_owned(), 25)],
    )]
    .into_iter()
    .collect();
    let watching = |schemas: &[&str]| {
        Decoder::watching(
            catalog.clone(),
            Arc::new(shapes.clone()),
            schemas.iter().map(|schema| (*schema).to_owned()).collect(),
        )
    };
    let mut decoder = watching(&["public"]);
    assert!(decoder.absorb(begin()).is_ok());
    assert!(
        decoder
            .absorb(relation(7, "docs", &[("id", 20), ("body", 25)]))
            .is_ok()
    );
    let added = decoder.absorb(relation(
        7,
        "docs",
        &[("id", 20), ("body", 25), ("tags", 25)],
    ));
    assert!(
        added
            .as_ref()
            .is_err_and(|error| error.0.contains("public.docs changed")),
        "{added:?}"
    );
    let retyped = watching(&["public"]).absorb(relation(7, "docs", &[("id", 20), ("body", 1043)]));
    assert!(retyped.is_err(), "a changed column type stops the feed");
    let new_table = watching(&["public"]).absorb(relation(8, "notes", &[("id", 20)]));
    assert!(
        new_table.is_err(),
        "a table created after start stops the feed"
    );
    let elsewhere = watching(&["other"]).absorb(relation(8, "notes", &[("id", 20)]));
    assert!(elsewhere.is_ok(), "a schema not watched is ignored");
}

/// A JSON cell is decoded into the standard form whichever kind of
/// column holds it: a `jsonb` cell loses a padded fraction, a `json`
/// cell is rewritten as its `jsonb` would read; both are then the text
/// a read of the same row returns and a literal is written as.
#[test]
fn json_cells_are_decoded_into_the_standard_form() {
    let catalog = Arc::new(Catalog::new(vec![DbTable::new(
        "docs",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("binary", ValueType::Json),
            DbColumn::new("plain", ValueType::Json),
        ],
    )]));
    let mut decoder = Decoder::new(catalog);
    let events = vec![
        begin(),
        relation(
            7,
            "docs",
            &[("id", 20), ("binary", 3802), ("plain", JSON_OID)],
        ),
        insert(
            7,
            &[
                "1",
                "{\"a\": 1.50, \"bb\": \"1.0\"}",
                "{ \"bb\":\"1.0\",\"a\":1.50, \"a\":15e-1 }",
            ],
        ),
        insert(7, &["2", "2.0", "2.0"]),
        commit("0/10"),
    ];
    let transactions: Vec<Transaction> = events
        .into_iter()
        .filter_map(|event| decoder.absorb(event).unwrap())
        .collect();
    let rows: Vec<&DataFrameRow> = transactions[0]
        .writes
        .iter()
        .map(|write| write.new_row_image().unwrap())
        .collect();
    let standard = Value::String("{\"a\": 1.5, \"bb\": \"1.0\"}".into());
    assert_eq!(rows[0].data["binary"], standard);
    assert_eq!(rows[0].data["plain"], standard);
    assert_eq!(rows[1].data["binary"], Value::String("2".into()));
    assert_eq!(rows[1].data["plain"], Value::String("2".into()));
}

/// An `UPDATE` whose `name` PostgreSQL sent as unchanged (a large
/// value the update did not touch, kind `u`) decodes to an image
/// without that column rather than failing, marked partial: the
/// engine completes it from the row it holds, or reads the row again.
#[test]
fn an_unchanged_toast_column_is_left_out_of_the_image() {
    let mut decoder = Decoder::new(catalog());
    let events = vec![
        begin(),
        xlog(
            "52000043477075626c69630070726f62655f74006400080169640000000014ffffffff006e616d650000000019ffffffff00706f696e74730000000014ffffffff00666c61670000000010ffffffff0064000000043affffffff007473000000045affffffff00616d6f756e7400000002bdffffffff007461670000000413ffffffff",
        ),
        xlog(
            "55000043474e000874000000013175740000000134740000000174740000000a323032362d30392d31317400000015323032362d30392d31312031303a30303a30302e357400000003312e357400000003612062",
        ),
        commit("0/3EFF508"),
    ];
    let before = partial_images();
    let transactions: Vec<Transaction> = events
        .into_iter()
        .filter_map(|event| decoder.absorb(event).unwrap())
        .collect();
    assert!(partial_images() > before, "the partial image is counted");
    assert_eq!(transactions.len(), 1, "{transactions:?}");
    let write = &transactions[0].writes[0];
    assert!(matches!(write, WriteQuery::UPDATE(_)));
    let image = write.new_row_image().unwrap();
    assert!(
        image.data.get("name").is_none(),
        "the unchanged column is absent, not NULL: {image:?}"
    );
    assert!(image.data.is_partial());
    assert_eq!(image.data["points"], Value::Int(4));
    assert_eq!(image.data["tag"], Value::String("a b".into()));
}

/// A recorded `pgoutput` session (PostgreSQL 15, `proto_version 1`,
/// text values): two inserts with quoting, nulls and every scalar
/// type; an update; a primary-key change, a delete and an insert on
/// an undeclared table; and a transaction that carried only a logical
/// message, which is a transaction with no writes. Each transaction
/// lands at the end of its commit record.
#[test]
fn decodes_a_recorded_session() {
    let mut decoder = Decoder::new(catalog());
    let events = vec![
        begin(),
        xlog(
            "52000043477075626c69630070726f62655f74006400080169640000000014ffffffff006e616d650000000019ffffffff00706f696e74730000000014ffffffff00666c61670000000010ffffffff0064000000043affffffff007473000000045affffffff00616d6f756e7400000002bdffffffff007461670000000413ffffffff",
        ),
        xlog(
            "49000043474e00087400000001317400000006697427732078740000000133740000000174740000000a323032362d30392d31317400000015323032362d30392d31312031303a30303a30302e357400000003312e357400000003612062",
        ),
        xlog("49000043474e00087400000001326e6e6e6e6e6e6e"),
        commit("0/3EFF460"),
        begin(),
        xlog(
            "55000043474e0008740000000131740000000772656e616d6564740000000134740000000174740000000a323032362d30392d31317400000015323032362d30392d31312031303a30303a30302e357400000003312e357400000003612062",
        ),
        commit("0/3EFF508"),
        begin(),
        xlog("55000043474b00087400000001326e6e6e6e6e6e6e4e00087400000001336e6e6e6e6e6e6e"),
        xlog("44000043474b00087400000001316e6e6e6e6e6e6e"),
        xlog("520000434e7075626c69630070726f62655f6f74686572006400010169640000000014ffffffff"),
        xlog("490000434e4e0001740000000139"),
        commit("0/3EFF6F8"),
        begin(),
        message("7"),
        commit("0/3EFF768"),
    ];
    let transactions: Vec<Transaction> = events
        .into_iter()
        .filter_map(|event| decoder.absorb(event).unwrap())
        .collect();
    assert_eq!(transactions.len(), 4, "{transactions:?}");

    assert_eq!(
        transactions[0].at,
        crate::sync::pg::lsn::parse("0/3EFF460").unwrap()
    );
    assert_eq!(transactions[0].writes.len(), 2);
    let image = transactions[0].writes[0].new_row_image().unwrap();
    assert_eq!(image.data["name"], Value::String("it's x".into()));
    assert_eq!(image.data["tag"], Value::String("a b".into()));
    assert_eq!(image.data["flag"], Value::Bool(true));
    assert_eq!(image.data["amount"], Value::Float(1.5));
    assert_eq!(
        image.data["d"],
        Value::Date(chrono::NaiveDate::from_ymd_opt(2026, 9, 11).unwrap())
    );
    assert!(matches!(image.data["ts"], Value::Datetime(_)));
    assert!(evaluate(
        &Where::condition("points", ComparisonOperator::GTE, 3),
        &image.data,
        &mut 0
    ));
    assert_eq!(
        transactions[0].writes[1].new_row_image().unwrap().data["name"],
        Value::Null
    );

    assert!(matches!(transactions[1].writes[0], WriteQuery::UPDATE(_)));
    assert_eq!(
        transactions[1].at,
        crate::sync::pg::lsn::parse("0/3EFF508").unwrap()
    );

    let last = &transactions[2].writes;
    assert_eq!(
        last.len(),
        3,
        "a key change is a delete and an insert; the undeclared table is skipped"
    );
    assert!(
        matches!(&last[0], WriteQuery::DELETE(d) if d.pkey_value.pkey_value["id"] == Value::Int(2))
    );
    assert!(
        matches!(&last[1], WriteQuery::INSERT(i) if i.pkey_value.pkey_value["id"] == Value::Int(3))
    );
    assert!(
        matches!(&last[2], WriteQuery::DELETE(d) if d.pkey_value.pkey_value["id"] == Value::Int(1))
    );
    assert_eq!(
        transactions[2].at,
        crate::sync::pg::lsn::parse("0/3EFF6F8").unwrap()
    );

    assert!(transactions[3].writes.is_empty());
    assert_eq!(
        transactions[3].at,
        crate::sync::pg::lsn::parse("0/3EFF768").unwrap()
    );
}
