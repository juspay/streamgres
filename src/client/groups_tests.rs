use super::*;
use crate::model::ColumnName;

/// A holder of a row: subscription `sub`, main part.
fn holder(sub: u64) -> IdSet<(SubId, QueryPart)> {
    IdSet::from_iter([(SubId(sub), QueryPart::main())])
}

/// A row keyed by `id` with one `name` column.
fn row(id: i64, name: &str) -> (DataFrameKey, DataFrameRow) {
    (
        DataFrameKey::from(HashMap::from([(ColumnName::from("id"), Value::Int(id))])),
        DataFrameRow::from(HashMap::from([
            (ColumnName::from("id"), Value::Int(id)),
            (ColumnName::from("name"), Value::from(name)),
        ])),
    )
}

/// A row two queries show stays on the client while either still
/// holds it, and the second holder's arrival sends nothing when the
/// image is the one already sent.
#[test]
fn a_row_stays_on_the_client_while_any_query_still_holds_it() {
    let table = TableName::from("t");
    let mut rows = Ledger::default();
    let (key, image) = row(1, "a");
    let first = account(&mut rows, &table, &key, Some(&image), holder(1));
    assert!(
        matches!(first, Some(RowOp::Put(..))),
        "the first holder puts the row"
    );
    let second = account(&mut rows, &table, &key, Some(&image), holder(2));
    assert!(
        second.is_none(),
        "the same image from a second holder sends nothing"
    );
    let released = account(&mut rows, &table, &key, None, holder(1));
    assert!(
        released.is_none(),
        "the first holder letting go deletes nothing the second shows"
    );
    let gone = account(&mut rows, &table, &key, None, holder(2));
    assert!(
        matches!(gone, Some(RowOp::Del(..))),
        "the last holder letting go deletes"
    );
    assert!(rows.is_empty());
}

/// A changed image is sent whoever holds the row, and a released
/// subscription owes exactly the rows only it showed.
#[test]
fn a_changed_image_is_sent_whoever_holds_the_row() {
    let table = TableName::from("t");
    let mut rows = Ledger::default();
    let (key, image) = row(1, "a");
    account(&mut rows, &table, &key, Some(&image), holder(1));
    let (_, changed) = row(1, "b");
    let again = account(&mut rows, &table, &key, Some(&changed), holder(2));
    assert!(
        matches!(again, Some(RowOp::Put(..))),
        "a changed image is sent"
    );
    let (key2, image2) = row(2, "only two");
    account(&mut rows, &table, &key2, Some(&image2), holder(2));
    let owed = release_rows(&mut rows, SubId(2));
    assert_eq!(
        owed,
        vec![(table.clone(), key2)],
        "only the row nobody else shows is deleted"
    );
    assert!(
        rows.get(&table)
            .is_some_and(|of_table| of_table.contains_key(&key)),
        "the shared row stays for the first holder"
    );
}

/// A group thread on its own: the engine side is this test, which
/// reads the commands the thread sends and hands it events.
struct Bench {
    core: Groups,
    commands: mpsc::UnboundedReceiver<Command<MultiTableReadQuery>>,
}

/// One fake connection: what its socket was sent.
#[derive(Debug)]
struct Tab {
    wsid: String,
    frames: mpsc::UnboundedReceiver<Outbound>,
}

/// One poke as a test reads it: the cookie it starts from and ends at,
/// the rows put (by id, with the name sent) and deleted, the queries
/// reported complete, and the mutation ids as the client would merge
/// them (part by part, the last part standing).
#[derive(Debug, PartialEq)]
struct Seen {
    base: Option<String>,
    cookie: String,
    puts: Vec<(i64, String)>,
    dels: Vec<i64>,
    got: Vec<String>,
    lmids: Vec<(String, i64)>,
    results: Vec<Json>,
}

impl Bench {
    /// A thread over one table `notes(id, name)`, the log's budget as
    /// given.
    fn new(log_bytes: &str) -> Self {
        let vars: HashMap<&str, &str> = HashMap::from([
            ("STREAMGRES_PG_DSN", "postgresql://none/none"),
            ("STREAMGRES_MASTER_PG_DSN", "postgresql://none/none"),
            ("STREAMGRES_QUERY_URL", "http://none/query"),
            ("STREAMGRES_MUTATE_URL", "http://none/push"),
            ("STREAMGRES_GROUP_LOG_BYTES", log_bytes),
        ]);
        let config = Config::from_lookup(|name| vars.get(name).map(|v| (*v).to_owned()))
            .expect("a configuration");
        let catalog = Catalog::new([crate::model::DbTable::new(
            "notes",
            ["id"],
            vec![
                crate::model::DbColumn::new("id", crate::model::ValueType::Int),
                crate::model::DbColumn::new("name", crate::model::ValueType::String),
            ],
        )]);
        let (outbox, commands) = mpsc::unbounded_channel();
        let (requests, _requests_rx) = mpsc::channel(16);
        let core = Groups {
            clients_table: TableName::from(config.clients_table().as_str()),
            mutations_table: TableName::from(config.mutations_table().as_str()),
            config: Arc::new(config),
            catalog: Arc::new(CatalogHandle::new(catalog)),
            shard: 0,
            stats: Stats::shared(),
            oldest: None,
            commands: outbox,
            requests,
            ready: true,
            readiness: watch::channel(true).0,
            backlog: Vec::new(),
            groups: HashMap::new(),
            by_sub: HashMap::new(),
            awaiting: HashMap::new(),
            pending: HashMap::new(),
            lmid_changes: HashMap::new(),
            result_changes: HashMap::new(),
            dirty: HashSet::new(),
            next_poke: 1,
            next_generation: 0,
        };
        Bench { core, commands }
    }

    /// Connect `wsid` to group `g` with `cookie`; the tab when accepted,
    /// the reason when told to start over.
    fn connect(&mut self, wsid: &str, cookie: Option<&str>) -> Result<Tab, String> {
        self.connect_with(wsid, cookie, Vec::new())
    }

    /// [`Bench::connect`] with `lmids` as what the clients table says
    /// at the moment of connecting.
    fn connect_with(
        &mut self,
        wsid: &str,
        cookie: Option<&str>,
        lmids: Vec<(String, i64)>,
    ) -> Result<Tab, String> {
        self.connect_full(wsid, cookie, lmids, Vec::new())
    }

    /// [`Bench::connect_with`] with `results` as what the results table
    /// holds for the group at the moment of connecting.
    fn connect_full(
        &mut self,
        wsid: &str,
        cookie: Option<&str>,
        lmids: Vec<(String, i64)>,
        results: Vec<MutationResult>,
    ) -> Result<Tab, String> {
        let (sink, frames) = mpsc::unbounded_channel();
        let socket = Socket {
            client: format!("client-{wsid}"),
            sink,
        };
        match self.core.connect(
            "g",
            wsid.to_owned(),
            socket,
            cookie.map(str::to_owned),
            lmids,
            results,
        ) {
            ConnectReply::Accepted => Ok(Tab {
                wsid: wsid.to_owned(),
                frames,
            }),
            ConnectReply::Reset { reason } => Err(reason),
        }
    }

    /// The application recorded mutation `lmid` of client `client` in
    /// group `g`: the write to the clients table, as the feed carries
    /// it.
    fn mutation_recorded(&mut self, client: &str, lmid: i64) {
        let table = self.core.clients_table.clone();
        let key = DataFrameKey::from(HashMap::from([
            (ColumnName::from("clientGroupID"), Value::from("g")),
            (ColumnName::from("clientID"), Value::from(client)),
        ]));
        let record = DataFrameRow::from(HashMap::from([
            (ColumnName::from("clientGroupID"), Value::from("g")),
            (ColumnName::from("clientID"), Value::from(client)),
            (ColumnName::from("lastMutationID"), Value::Int(lmid)),
        ]));
        self.core
            .note_lmid(&WriteQuery::INSERT(crate::model::InsertQuery {
                table,
                pkey_value: key,
                record,
            }));
    }

    /// The application recorded `result` (JSON text, as the feed carries
    /// a JSON column) for mutation `id` of client `client` in group `g`.
    fn result_recorded(&mut self, client: &str, id: i64, result: &str) {
        let table = self.core.mutations_table.clone();
        let (key, record) = result_row("g", client, id, Some(result));
        self.core
            .note_result(&WriteQuery::INSERT(crate::model::InsertQuery {
                table,
                pkey_value: key,
                record,
            }));
    }

    /// The application cleaned up the result of mutation `id` of
    /// client `client` in group `g`: a delete, carrying the row's key.
    fn result_cleaned(&mut self, client: &str, id: i64) {
        let table = self.core.mutations_table.clone();
        let (key, _) = result_row("g", client, id, None);
        self.core
            .note_result(&WriteQuery::DELETE(crate::model::DeleteQuery {
                table,
                pkey_value: key,
            }));
    }

    /// The tab desires the query `hash`; the engine side registers it
    /// as `sub`, delivers `rows` and reports it complete.
    fn hydrate(&mut self, tab: &Tab, hash: &str, sub: u64, rows: &[(i64, &str)]) {
        let query = MultiTableReadQuery::single(crate::model::SingleTableReadQuery::new(
            "notes",
            crate::model::Where::AND(Vec::new()),
            crate::model::OrderBy::new("id", crate::model::Order::ASC),
            u32::MAX,
        ));
        self.core.desired(
            "g",
            &format!("client-{}", tab.wsid),
            vec![DesiredOp::Put {
                hash: hash.to_owned(),
                name: hash.to_owned(),
                ttl: None,
                planned: Some(Ok(Box::new(Translated {
                    query,
                    hidden: HashSet::new(),
                    uncursored: None,
                }))),
            }],
        );
        let token = loop {
            match self.commands.try_recv().expect("a registration is sent") {
                Command::Register { token, .. } => break token,
                _ => continue,
            }
        };
        self.core.event(Event::Registered {
            token,
            sub: SubId(sub),
            updates: rows.iter().map(|(id, name)| put(sub, *id, name)).collect(),
            reads: 1,
        });
        self.core.event(Event::Hydrated(vec![SubId(sub)]));
        self.core.flush();
    }

    /// Deltas arrive from the engine side and the thread flushes.
    fn deliver(&mut self, updates: Vec<Delta>) {
        self.core.event(Event::Landed { updates });
        self.core.flush();
    }

    /// The group's version, as its cookie.
    fn cookie(&self) -> String {
        protocol::cookie(self.core.groups["g"].version)
    }
}

impl Tab {
    /// Every poke the tab's socket was sent since the last look.
    fn pokes(&mut self) -> Vec<Seen> {
        let mut out = Vec::new();
        while let Ok(outbound) = self.frames.try_recv() {
            let Outbound::Poke { frames, .. } = outbound else {
                continue;
            };
            let mut seen = Seen {
                base: None,
                cookie: String::new(),
                puts: Vec::new(),
                dels: Vec::new(),
                got: Vec::new(),
                lmids: Vec::new(),
                results: Vec::new(),
            };
            let mut merged_lmids: HashMap<String, i64> = HashMap::new();
            for frame in frames.iter() {
                let parsed: Json = serde_json::from_slice(frame).expect("a JSON frame");
                let (tag, body) = (parsed[0].as_str().unwrap_or(""), &parsed[1]);
                match tag {
                    "pokeStart" => {
                        seen.base = body["baseCookie"].as_str().map(str::to_owned);
                    }
                    "pokeEnd" => seen.cookie = body["cookie"].as_str().unwrap_or("").to_owned(),
                    _ => {
                        for (client, lmid) in body["lastMutationIDChanges"]
                            .as_object()
                            .into_iter()
                            .flatten()
                        {
                            merged_lmids.insert(client.clone(), lmid.as_i64().unwrap_or(-1));
                        }
                        seen.results.extend(
                            body["mutationsPatch"]
                                .as_array()
                                .into_iter()
                                .flatten()
                                .cloned(),
                        );
                        for op in body["rowsPatch"].as_array().into_iter().flatten() {
                            if op["op"] == "put" {
                                seen.puts.push((
                                    op["value"]["id"].as_i64().unwrap_or(-1),
                                    op["value"]["name"].as_str().unwrap_or("").to_owned(),
                                ));
                            } else {
                                seen.dels.push(op["id"]["id"].as_i64().unwrap_or(-1));
                            }
                        }
                        for op in body["gotQueriesPatch"].as_array().into_iter().flatten() {
                            seen.got.push(op["hash"].as_str().unwrap_or("").to_owned());
                        }
                    }
                }
            }
            seen.puts.sort();
            seen.dels.sort_unstable();
            seen.lmids = merged_lmids.into_iter().collect();
            seen.lmids.sort();
            out.push(seen);
        }
        out
    }
}

/// A results-table row of group `group`: its key (group, client,
/// mutation) and its image, with `result` when there is one.
fn result_row(
    group: &str,
    client: &str,
    id: i64,
    result: Option<&str>,
) -> (DataFrameKey, DataFrameRow) {
    let mut columns = vec![
        (ColumnName::from("clientGroupID"), Value::from(group)),
        (ColumnName::from("clientID"), Value::from(client)),
        (ColumnName::from("mutationID"), Value::Int(id)),
    ];
    let key = DataFrameKey::from(columns.iter().cloned().collect::<HashMap<_, _>>());
    if let Some(result) = result {
        columns.push((ColumnName::from("result"), Value::from(result)));
    }
    (
        key,
        DataFrameRow::from(columns.into_iter().collect::<HashMap<_, _>>()),
    )
}

/// Subscription `sub` shows the note `id` named `name`.
fn put(sub: u64, id: i64, name: &str) -> Delta {
    let (key, image) = row(id, name);
    Delta {
        table: TableName::from("notes"),
        op: DataFrameOperation::Add(key, image),
        audiences: vec![crate::ivm::Audience {
            part: QueryPart::main(),
            subs: crate::ivm::Subs::One(SubId(sub)),
        }],
    }
}

/// Subscription `sub` no longer shows the note `id`.
fn gone(sub: u64, id: i64) -> Delta {
    let (key, image) = row(id, "");
    Delta {
        table: TableName::from("notes"),
        op: DataFrameOperation::Delete(key, image),
        audiences: vec![crate::ivm::Audience {
            part: QueryPart::main(),
            subs: crate::ivm::Subs::One(SubId(sub)),
        }],
    }
}

/// Run `body` where the thread's timers can be spawned.
fn on_local<T>(body: impl FnOnce() -> T) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&runtime, async { body() })
}

/// A group with no connection stands still: what changes while its
/// client is away is accounted and waits, no poke is built and the
/// version does not move, so the client that returns with its cookie
/// is accepted and its next poke carries exactly the net of what it
/// missed, once.
#[test]
fn a_client_that_returns_is_sent_what_it_missed() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut tab = bench.connect("a1", None).expect("accepted");
        bench.hydrate(&tab, "h1", 1, &[(1, "one"), (2, "two")]);
        let first = tab.pokes();
        let last = first.last().expect("a poke");
        assert_eq!(last.cookie, bench.cookie());
        assert_eq!(last.got, vec!["h1"]);
        let left_at = bench.cookie();
        bench.core.disconnect("g", "a1");

        bench.deliver(vec![put(1, 3, "three"), gone(1, 1)]);
        bench.deliver(vec![put(1, 3, "three, renamed")]);
        bench.deliver(vec![put(1, 4, "four"), gone(1, 4)]);
        assert_eq!(
            bench.cookie(),
            left_at,
            "the group did not move while nobody listened"
        );
        assert!(bench.core.groups["g"].log.pokes.len() <= first.len());

        let mut back = bench
            .connect("a2", Some(&left_at))
            .expect("the cookie still fits");
        bench.core.flush();
        let pokes = back.pokes();
        assert_eq!(pokes.len(), 1, "{pokes:?}");
        assert_eq!(pokes[0].base.as_deref(), Some(left_at.as_str()));
        assert_eq!(pokes[0].puts, vec![(3, "three, renamed".to_owned())]);
        assert_eq!(pokes[0].dels, vec![1, 4]);
        assert_eq!(pokes[0].cookie, bench.cookie());
        let stats = &bench.core.stats;
        assert_eq!(stats.connects_reset.load(Ordering::Relaxed), 0);
    });
}

/// A tab that joins a group under way without a cookie is sent the
/// group's whole state as one poke from nothing, and the tab already
/// there keeps its subscriptions and goes on hearing: nothing is
/// unregistered, and the next change reaches both from the same
/// cookie.
#[test]
fn a_tab_without_a_cookie_joins_a_group_under_way() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut first = bench.connect("a", None).expect("accepted");
        bench.hydrate(&first, "h1", 1, &[(1, "one"), (2, "two")]);
        bench.deliver(vec![put(1, 3, "three"), gone(1, 2)]);
        first.pokes();
        let at = bench.cookie();

        let mut second = bench.connect("b", None).expect("accepted, not reset");
        let caught_up = second.pokes();
        assert_eq!(caught_up.len(), 1, "{caught_up:?}");
        assert_eq!(caught_up[0].base, None);
        assert_eq!(caught_up[0].cookie, at);
        assert_eq!(
            caught_up[0].puts,
            vec![(1, "one".to_owned()), (3, "three".to_owned())]
        );
        assert_eq!(caught_up[0].got, vec!["h1"]);
        assert!(
            first.pokes().is_empty(),
            "the first tab hears nothing of it"
        );
        assert!(bench.core.groups["g"].subs.contains(&SubId(1)));
        while let Ok(command) = bench.commands.try_recv() {
            assert!(
                !matches!(command, Command::Unregister(_) | Command::UnregisterAll(_)),
                "the group's subscriptions were let go"
            );
        }

        bench.deliver(vec![put(1, 5, "five")]);
        let (to_first, to_second) = (first.pokes(), second.pokes());
        assert_eq!(to_first, to_second);
        let change = to_first.last().expect("a poke");
        assert_eq!(change.base.as_deref(), Some(at.as_str()));
        assert_eq!(change.puts, vec![(5, "five".to_owned())]);
    });
}

/// A tab that was away while another kept the group moving returns
/// with an older cookie and is sent the pokes after it, as they were;
/// with nothing logged, or a cookie the log no longer reaches, it is
/// told to start over, as is a cookie this server never wrote or one
/// for a group it does not hold.
#[test]
fn a_tab_behind_the_group_is_sent_the_logged_pokes() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut stays = bench.connect("a", None).expect("accepted");
        bench.hydrate(&stays, "h1", 1, &[(1, "one")]);
        let leaves = bench.connect("b", Some(&bench.cookie())).expect("accepted");
        let left_at = bench.cookie();
        bench.core.disconnect("g", &leaves.wsid);
        stays.pokes();

        bench.deliver(vec![put(1, 2, "two")]);
        bench.deliver(vec![gone(1, 1)]);
        let heard = stays.pokes();
        assert_eq!(heard.len(), 2);

        let mut back = bench
            .connect("b2", Some(&left_at))
            .expect("caught up from the log");
        assert_eq!(back.pokes(), heard, "the same pokes, in order");
        bench.deliver(vec![put(1, 3, "three")]);
        assert_eq!(back.pokes(), stays.pokes());
        assert_eq!(
            bench.core.stats.connects_from_log.load(Ordering::Relaxed),
            1
        );

        assert!(
            bench.connect("c", Some("zz")).is_err(),
            "not a cookie of ours"
        );
        let ahead = protocol::cookie(bench.core.groups["g"].version + 5);
        assert!(
            bench.connect("d", Some(&ahead)).is_err(),
            "ahead of the group"
        );

        let mut unlogged = Bench::new("0");
        let mut tab = unlogged.connect("a", None).expect("accepted");
        unlogged.hydrate(&tab, "h1", 1, &[(1, "one")]);
        let old = unlogged.cookie();
        unlogged.deliver(vec![put(1, 2, "two")]);
        tab.pokes();
        let reason = unlogged
            .connect("b", Some(&old))
            .expect_err("nothing is kept");
        assert!(reason.contains("not kept"), "{reason}");
        let mut empty = Bench::new("262144");
        assert!(empty.connect("x", Some("01")).is_err(), "no such group");
    });
}

/// A client that returns behind the log is told the mutation ids as
/// they are now, with the first poke it is sent: every replayed poke
/// closes with the ids read at connect merged into the group's (the
/// client merges a poke's parts in order and refuses an id that goes
/// back, so none may tell less), its rows and cookies as they were;
/// the group then hears the ids once, in a poke of their own, and a
/// tab joining without a cookie gets them in its state poke. Without
/// this, a poke replayed from before the application processed a
/// mutation made the client rebase it against rows the poke had
/// removed, fail, and reconnect into the same replay.
#[test]
fn a_client_behind_the_log_is_told_the_mutation_ids_as_they_are_now() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut stays = bench.connect("a", None).expect("accepted");
        bench.hydrate(&stays, "h1", 1, &[(1, "one")]);
        let leaves = bench.connect("b", Some(&bench.cookie())).expect("accepted");
        let left_at = bench.cookie();
        bench.core.disconnect("g", &leaves.wsid);
        stays.pokes();

        bench.deliver(vec![put(1, 2, "two")]);
        bench.mutation_recorded("x", 3);
        bench.deliver(vec![gone(1, 1)]);
        bench.deliver(vec![put(1, 3, "three")]);
        let heard = stays.pokes();
        assert_eq!(heard.len(), 3);
        assert!(heard[0].lmids.is_empty());
        assert_eq!(heard[1].lmids, vec![("x".to_owned(), 3)]);
        assert!(heard[2].lmids.is_empty());

        let now = vec![("x".to_owned(), 5), ("y".to_owned(), 1)];
        let mut back = bench
            .connect_with("b2", Some(&left_at), now.clone())
            .expect("caught up from the log");
        let replayed = back.pokes();
        assert_eq!(replayed.len(), heard.len(), "{replayed:?}");
        for (poke, original) in replayed.iter().zip(&heard) {
            assert_eq!(
                poke.lmids, now,
                "the ids as they are now, in every replayed poke"
            );
            assert_eq!(
                (&poke.base, &poke.cookie, &poke.puts, &poke.dels, &poke.got),
                (
                    &original.base,
                    &original.cookie,
                    &original.puts,
                    &original.dels,
                    &original.got
                ),
                "the rest as it was"
            );
        }

        bench.core.flush();
        let told = back.pokes();
        assert_eq!(told.len(), 1, "the ids go out to the group once: {told:?}");
        assert_eq!(told[0].lmids, now);
        assert!(told[0].puts.is_empty() && told[0].dels.is_empty());
        assert_eq!(told[0].base.as_deref(), Some(heard[2].cookie.as_str()));
        assert_eq!(stays.pokes(), told, "the tab that stayed hears the same");

        let mut fresh = bench.connect("c", None).expect("accepted");
        let state = fresh.pokes();
        assert_eq!(state.len(), 1);
        assert_eq!(state[0].base, None);
        assert_eq!(state[0].lmids, now);
        assert_eq!(
            state[0].puts,
            vec![(2, "two".to_owned()), (3, "three".to_owned())]
        );
    });
}

/// The result of a mutation the application refused goes out in the
/// same poke as the mutation's id, to every connection of the group
/// (the client settles its mutations from the results before it counts
/// the id, so the mutation is rejected with the application's error);
/// the cleanup that follows the client's acknowledgement goes out as a
/// `del` the same way.
#[test]
fn a_mutation_result_goes_out_with_its_id() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut a = bench.connect("a", None).expect("accepted");
        bench.hydrate(&a, "h1", 1, &[(1, "one")]);
        let mut b = bench.connect("b", Some(&bench.cookie())).expect("accepted");
        a.pokes();
        b.pokes();
        let refused = r#"{"error":"app","message":"Conversation not found"}"#;

        bench.mutation_recorded("client-a", 22);
        bench.result_recorded("client-a", 22, refused);
        bench.core.flush();
        let heard = a.pokes();
        assert_eq!(
            heard.len(),
            1,
            "the id and the result in one poke: {heard:?}"
        );
        assert_eq!(heard[0].lmids, vec![("client-a".to_owned(), 22)]);
        assert_eq!(
            heard[0].results,
            vec![protocol::result_put(
                "client-a",
                22,
                serde_json::from_str(refused).expect("JSON")
            )]
        );
        assert_eq!(b.pokes(), heard, "every connection of the group hears it");
        assert_eq!(bench.core.stats.mutation_results.load(Ordering::Relaxed), 1);

        bench.result_cleaned("client-a", 22);
        bench.core.flush();
        let cleaned = a.pokes();
        assert_eq!(cleaned.len(), 1);
        assert_eq!(
            cleaned[0].results,
            vec![protocol::result_del("client-a", 22)]
        );
        assert!(cleaned[0].lmids.is_empty());
    });
}

/// A result heard while nobody listens waits with the group, no poke
/// built and the version standing still, and goes out once a client is
/// back.
#[test]
fn a_result_waits_while_nobody_listens() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut tab = bench.connect("a", None).expect("accepted");
        bench.hydrate(&tab, "h1", 1, &[(1, "one")]);
        tab.pokes();
        let left_at = bench.cookie();
        bench.core.disconnect("g", "a");

        bench.result_recorded("client-a", 5, r#"{"error":"app"}"#);
        bench.core.flush();
        assert_eq!(
            bench.cookie(),
            left_at,
            "nothing built while nobody listens"
        );

        let mut back = bench.connect("a2", Some(&left_at)).expect("current");
        bench.core.flush();
        let pokes = back.pokes();
        assert_eq!(pokes.len(), 1, "{pokes:?}");
        assert_eq!(pokes[0].base.as_deref(), Some(left_at.as_str()));
        assert_eq!(
            pokes[0].results,
            vec![protocol::result_put("client-a", 5, json!({"error": "app"}))]
        );
    });
}

/// The results waiting in the table at connect go out with the ids:
/// in every poke replayed to a client behind the log (so a pending
/// mutation the ids settle is rejected with its error, not taken for a
/// success), in the state poke of a tab joining without a cookie, and
/// to the group once, in a poke of their own; a result put again is
/// the same entry, which changes nothing on a client that has it.
#[test]
fn a_connecting_client_is_told_the_results_waiting_with_the_ids() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut stays = bench.connect("a", None).expect("accepted");
        bench.hydrate(&stays, "h1", 1, &[(1, "one")]);
        let leaves = bench.connect("b", Some(&bench.cookie())).expect("accepted");
        let left_at = bench.cookie();
        bench.core.disconnect("g", &leaves.wsid);
        stays.pokes();
        bench.deliver(vec![put(1, 2, "two")]);
        bench.deliver(vec![put(1, 3, "three")]);
        let heard = stays.pokes();
        assert_eq!(heard.len(), 2);

        let waiting = MutationResult {
            client: "client-b".to_owned(),
            id: 7,
            result: json!({"error": "app", "message": "denied"}),
        };
        let entry = protocol::result_put("client-b", 7, waiting.result.clone());
        let mut back = bench
            .connect_full(
                "b2",
                Some(&left_at),
                vec![("client-b".to_owned(), 7)],
                vec![waiting.clone()],
            )
            .expect("caught up from the log");
        let replayed = back.pokes();
        assert_eq!(replayed.len(), heard.len());
        for (poke, original) in replayed.iter().zip(&heard) {
            assert_eq!(poke.lmids, vec![("client-b".to_owned(), 7)]);
            assert_eq!(poke.results, vec![entry.clone()], "the result with the ids");
            assert_eq!(
                (&poke.cookie, &poke.puts),
                (&original.cookie, &original.puts)
            );
        }

        bench.core.flush();
        let told = back.pokes();
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!(told[0].results, vec![entry.clone()]);
        assert_eq!(stays.pokes(), told, "the group hears it once");

        let mut fresh = bench
            .connect_full("c", None, Vec::new(), vec![waiting])
            .expect("accepted");
        let state = fresh.pokes();
        assert_eq!(state.len(), 1);
        assert_eq!(state[0].base, None);
        assert_eq!(state[0].results, vec![entry]);
    });
}

/// A result for a group this thread does not hold (another thread's,
/// or a group connected to another server) is let go at the flush:
/// nothing is kept for it, no poke is built and it is not counted.
#[test]
fn a_result_for_a_group_held_elsewhere_is_let_go() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut tab = bench.connect("a", None).expect("accepted");
        bench.hydrate(&tab, "h1", 1, &[(1, "one")]);
        tab.pokes();
        let at = bench.cookie();
        let table = bench.core.mutations_table.clone();
        let (key, record) = result_row("elsewhere", "client-x", 3, Some(r#"{"error":"app"}"#));
        bench
            .core
            .note_result(&WriteQuery::INSERT(crate::model::InsertQuery {
                table,
                pkey_value: key,
                record,
            }));
        bench.core.flush();
        assert!(tab.pokes().is_empty());
        assert_eq!(bench.cookie(), at);
        assert!(bench.core.result_changes.is_empty());
        assert!(bench.core.dirty.is_empty());
        assert_eq!(bench.core.stats.mutation_results.load(Ordering::Relaxed), 0);
    });
}

/// A write to the results table that names no group, client or
/// mutation, or whose result is not JSON, is passed over: nothing is
/// queued and no poke is built.
#[test]
fn a_result_the_group_cannot_read_is_passed_over() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut tab = bench.connect("a", None).expect("accepted");
        bench.hydrate(&tab, "h1", 1, &[(1, "one")]);
        tab.pokes();
        let at = bench.cookie();
        bench.result_recorded("client-a", 9, "not JSON");
        let table = bench.core.mutations_table.clone();
        bench
            .core
            .note_result(&WriteQuery::INSERT(crate::model::InsertQuery {
                table,
                pkey_value: DataFrameKey::from(HashMap::from([(
                    ColumnName::from("clientID"),
                    Value::from("client-a"),
                )])),
                record: DataFrameRow::from(HashMap::from([(
                    ColumnName::from("clientID"),
                    Value::from("client-a"),
                )])),
            }));
        bench.core.flush();
        assert!(tab.pokes().is_empty());
        assert_eq!(bench.cookie(), at);
        assert_eq!(bench.core.stats.mutation_results.load(Ordering::Relaxed), 0);
    });
}

/// A socket that died unnoticed is still sent to, and what it is sent
/// is logged like any poke: the client that returns with the cookie it
/// last received, while its dead socket is still attached, is sent
/// every poke after it, in order, many more than a handful, and hears
/// what follows; the dead socket's later departure changes nothing.
#[test]
fn a_client_whose_socket_died_unnoticed_is_caught_up() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut dead = bench.connect("a", None).expect("accepted");
        bench.hydrate(&dead, "h1", 1, &[(1, "one")]);
        let last_received = bench.cookie();
        dead.pokes();
        for id in 2..=201 {
            bench.deliver(vec![put(1, id, "written while nobody heard")]);
        }
        let unheard = dead.pokes();
        assert_eq!(unheard.len(), 200);

        let mut back = bench
            .connect("a-again", Some(&last_received))
            .expect("caught up");
        let replayed = back.pokes();
        assert_eq!(
            replayed, unheard,
            "every poke after its cookie, as it was sent"
        );
        assert_eq!(replayed[0].base.as_deref(), Some(last_received.as_str()));
        assert_eq!(
            replayed.last().map(|poke| poke.cookie.clone()),
            Some(bench.cookie())
        );

        bench.core.disconnect("g", "a");
        bench.deliver(vec![put(1, 500, "after")]);
        let after = back.pokes();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].puts, vec![(500, "after".to_owned())]);
    });
}

/// The two ways of keeping what a client missed meet without a gap or
/// an overlap. A socket dies unnoticed at cookie `c`: the pokes sent to
/// it meanwhile are in the log. The server then learns of it and the
/// group stands still: what changes from there on waits as one
/// operation per row. The client that returns much later with `c` is
/// sent the logged pokes as they were, which bring it to where the
/// group stopped, and then one poke from there with the net of the
/// rest; had it received some of the logged pokes before dying, its
/// cookie says so and it is sent only the ones after it.
#[test]
fn a_long_absence_is_the_logged_pokes_and_then_the_waiting_rows() {
    on_local(|| {
        let mut bench = Bench::new("262144");
        let mut dead = bench.connect("a", None).expect("accepted");
        bench.hydrate(&dead, "h1", 1, &[(1, "one")]);
        let last_received = bench.cookie();
        dead.pokes();
        for id in 2..=6 {
            bench.deliver(vec![put(1, id, "sent to the dead socket")]);
        }
        let unheard = dead.pokes();
        let partly = unheard[1].cookie.clone();
        bench.core.disconnect("g", "a");
        let stopped_at = bench.cookie();

        bench.deliver(vec![put(1, 7, "seven")]);
        bench.deliver(vec![put(1, 7, "seven, renamed"), gone(1, 2)]);
        bench.deliver(vec![put(1, 8, "eight"), gone(1, 8)]);
        assert_eq!(bench.cookie(), stopped_at);

        let mut back = bench
            .connect("a2", Some(&last_received))
            .expect("caught up");
        bench.core.flush();
        let pokes = back.pokes();
        assert_eq!(pokes.len(), unheard.len() + 1, "{pokes:?}");
        assert_eq!(pokes[..unheard.len()], unheard[..]);
        let rest = pokes.last().expect("the waiting rows");
        assert_eq!(rest.base.as_deref(), Some(stopped_at.as_str()));
        assert_eq!(rest.puts, vec![(7, "seven, renamed".to_owned())]);
        assert_eq!(rest.dels, vec![2, 8]);
        assert_eq!(rest.cookie, bench.cookie());

        let mut other = Bench::new("262144");
        let mut tab = other.connect("a", None).expect("accepted");
        other.hydrate(&tab, "h1", 1, &[(1, "one")]);
        tab.pokes();
        for id in 2..=6 {
            other.deliver(vec![put(1, id, "sent to the dead socket")]);
        }
        let sent = tab.pokes();
        assert_eq!(sent[1].cookie, partly);
        other.core.disconnect("g", "a");
        let mut half = other.connect("a2", Some(&partly)).expect("caught up");
        assert_eq!(
            half.pokes(),
            sent[2..],
            "only the pokes after the one it last received"
        );
    });
}

/// The log keeps the newest pokes within its budget without a gap:
/// every poke is pushed and the oldest are dropped until the rest fit,
/// however many that is, and a poke larger than the budget empties it,
/// since nothing older can be continued from without it.
#[test]
fn the_poke_log_is_bounded_and_gapless() {
    let frames = |bytes: usize| -> Arc<[Bytes]> {
        vec![Bytes::from(vec![b'x'; bytes - FRAME_OVERHEAD])].into()
    };
    let mut log = PokeLog::default();
    for version in 1..=5 {
        log.push(version, "p", &frames(400), 1_000);
    }
    assert_eq!(log.pokes.len(), 2);
    assert_eq!(log.bytes, 800);
    assert!(log.after(2).is_none(), "version 3 is gone");
    assert_eq!(log.after(3).map(|pokes| pokes.len()), Some(2));
    assert_eq!(log.after(4).map(|pokes| pokes.len()), Some(1));
    log.push(6, "p", &frames(5_000), 1_000);
    assert!(log.pokes.is_empty() && log.bytes == 0);
    assert!(log.after(5).is_none());
    for version in 7..=1_006 {
        log.push(version, "p", &frames(100), 256 * 1024);
    }
    assert_eq!(log.pokes.len(), 1_000, "only the bytes bound it");
    assert_eq!(log.after(6).map(|pokes| pokes.len()), Some(1_000));
}

/// A table `t` and `n` rows on its layout, each with an `id` and a
/// `name` (and a JSON `meta`), as the feed decodes them.
fn images(n: i64, name: &str) -> (Catalog, TableName, Vec<DataFrameRow>) {
    use crate::model::{DbColumn, DbTable, ValueType};
    let table = DbTable::new(
        "t",
        ["id"],
        vec![
            DbColumn::new("id", ValueType::Int),
            DbColumn::new("name", ValueType::String),
            DbColumn::new("meta", ValueType::Json),
        ],
    );
    let layout = table.row_schema().clone();
    let rows = (0..n)
        .map(|id| {
            let values = layout
                .names()
                .iter()
                .map(|column| match column.as_str() {
                    "id" => Value::Int(id),
                    "name" => Value::from(format!("{name} \"{id}\"")),
                    _ => Value::from(format!(r#"{{"n":{id}}}"#)),
                })
                .collect();
            DataFrameRow::from(RowData::with_schema(layout.clone(), values))
        })
        .collect();
    (Catalog::new(vec![table]), TableName::from("t"), rows)
}

/// The put of `row` as `wire::write_put` writes it, cache aside.
fn written(catalog: &Catalog, row: &DataFrameRow) -> Vec<u8> {
    let mut bytes = Vec::new();
    wire::write_put(&mut bytes, catalog.table("t").unwrap(), row);
    bytes
}

/// PART_FRAMING is the number of bytes `part_frame` writes around a
/// numeric poke id and its entries; it is derived from a copy of the
/// same literals, so this test keeps the constant and the code in step
/// (a change to part_frame breaks it).
#[test]
fn part_framing_matches_part_frame() {
    for id in ["1", "42", "18446744073709551615"] {
        assert_eq!(
            part_frame(id, None, &[]).len(),
            PART_FRAMING + id.len(),
            "PART_FRAMING counts what part_frame writes for id {id}"
        );
    }
}

/// A row is serialized the first time it is sent and its bytes are
/// reused by every later poke that carries it, in another flush and
/// for another group, byte for byte the same frames.
#[test]
fn a_row_is_serialized_once_for_every_send() {
    let (catalog, table, rows) = images(3, "a");
    let stats = Stats::new();
    let patches: Vec<Patch<'_>> = rows.iter().map(|row| Patch::Put(&table, row)).collect();
    let poke = |id: &str| build_poke(&catalog, &stats, 2, id, None, "01", Vec::new(), &patches);
    let (first, puts, _) = poke("1");
    assert_eq!(puts, 3);
    assert_eq!(stats.rows_serialized.load(Ordering::Relaxed), 3);
    assert_eq!(stats.rows_shared.load(Ordering::Relaxed), 0);
    for row in &rows {
        assert_eq!(
            row.data.wire().get().map(|bytes| bytes.to_vec()),
            Some(written(&catalog, row)),
            "the bytes kept on the image are the row's put"
        );
    }
    let (second, puts, _) = poke("1");
    assert_eq!(puts, 3);
    assert_eq!(
        stats.rows_serialized.load(Ordering::Relaxed),
        3,
        "nothing serialized again"
    );
    assert_eq!(stats.rows_shared.load(Ordering::Relaxed), 3);
    assert_eq!(first, second, "the same frames from the kept bytes");
}

/// A partial image (a column the feed left out as unchanged) reaching
/// a client is counted when it is first turned into JSON; whole images
/// are not. The engine never sends one, so the count is the alarm.
#[test]
fn a_partial_row_sent_is_counted() {
    let (catalog, table, rows) = images(2, "a");
    let partial = DataFrameRow::from(RowData::partial(
        rows[0]
            .data
            .iter()
            .filter(|(column, _)| column.as_str() == "id")
            .map(|(column, value)| (column.clone(), value.clone()))
            .collect(),
    ));
    let stats = Stats::new();
    let patches = [Patch::Put(&table, &rows[1]), Patch::Put(&table, &partial)];
    build_poke(&catalog, &stats, 2, "1", None, "01", Vec::new(), &patches);
    assert_eq!(stats.rows_serialized.load(Ordering::Relaxed), 2);
    assert_eq!(stats.partial_rows_sent.load(Ordering::Relaxed), 1);
}

/// A changed row is a new image: it is written anew, and the bytes
/// kept on the image it replaced stay that image's.
#[test]
fn a_changed_row_is_written_anew() {
    let (catalog, table, before) = images(1, "before");
    let (_, _, after) = images(1, "after");
    let after = DataFrameRow::from(RowData::with_schema(
        catalog.table("t").unwrap().row_schema().clone(),
        after[0].data.values().cloned().collect(),
    ));
    let stats = Stats::new();
    let old = put_fragment(&catalog, &stats, &table, &before[0]).unwrap();
    let new = put_fragment(&catalog, &stats, &table, &after).unwrap();
    assert_eq!(stats.rows_serialized.load(Ordering::Relaxed), 2);
    assert!(String::from_utf8_lossy(&old).contains("before"));
    assert!(String::from_utf8_lossy(&new).contains("after"));
    assert_eq!(new.to_vec(), written(&catalog, &after));
    assert_eq!(
        before[0].data.wire().get(),
        Some(&old),
        "the old image keeps its own bytes"
    );
}

/// Group threads sending the same rows at once each get the row's
/// put, the same bytes as one thread alone, and every image ends up
/// holding exactly those bytes, however the threads raced to fill it.
#[test]
fn group_threads_racing_on_a_row_agree() {
    const THREADS: usize = 8;
    let (catalog, table, rows) = images(2_000, "raced");
    let expected: Vec<Vec<u8>> = rows.iter().map(|row| written(&catalog, row)).collect();
    let stats = Stats::new();
    let start = std::sync::Barrier::new(THREADS);
    let seen: Vec<Vec<Bytes>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    rows.iter()
                        .map(|row| put_fragment(&catalog, &stats, &table, row).unwrap())
                        .collect::<Vec<Bytes>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    });
    for of_thread in &seen {
        for (bytes, want) in of_thread.iter().zip(&expected) {
            assert_eq!(&bytes[..], &want[..], "every thread sends the row's put");
        }
    }
    for (row, want) in rows.iter().zip(&expected) {
        assert_eq!(&row.data.wire().get().unwrap()[..], &want[..]);
    }
    let serialized = stats.rows_serialized.load(Ordering::Relaxed) as usize;
    let shared = stats.rows_shared.load(Ordering::Relaxed) as usize;
    assert_eq!(serialized + shared, THREADS * rows.len());
    assert!(serialized >= rows.len(), "each row written at least once");
}

/// What a users-sized poke costs: rows looked up column by column
/// (the writer before the table plan), written from the plan, and
/// sent again from the bytes kept on them. Run with
/// `cargo test --release --lib users_poke_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn users_poke_cost() {
    use crate::model::{DbColumn, DbTable, RowSchema, ValueType};
    const ROWS: usize = 5_526;
    let mut columns = vec![
        DbColumn::new("id", ValueType::String),
        DbColumn::new("email", ValueType::String),
        DbColumn::new("name", ValueType::String),
        DbColumn::new("avatarUrl", ValueType::String),
        DbColumn::new("preferences", ValueType::Json),
        DbColumn::new("createdAt", ValueType::Timestamp),
        DbColumn::new("updatedAt", ValueType::Timestamp),
        DbColumn::new("lastSeenAt", ValueType::Timestamp),
        DbColumn::new("isActive", ValueType::Bool),
        DbColumn::new("isBot", ValueType::Bool),
        DbColumn::new("role", ValueType::String),
        DbColumn::new("timezone", ValueType::String),
        DbColumn::new("workspaceId", ValueType::String),
    ];
    for extra in 0..7 {
        columns.push(DbColumn::new(format!("field{extra}"), ValueType::String));
    }
    let table = DbTable::new("users", ["id"], columns);
    let layout = table.row_schema().clone();
    let cell = |column: &str, row: usize| -> Value {
        match column {
            "id" => Value::from(format!("u{row:08}x7f3kq2")),
            "email" => Value::from(format!("person.{row}@example.com")),
            "name" => Value::from(format!("Person Number {row}")),
            "avatarUrl" => Value::from(format!("https://cdn.example.com/a/{row}.png?s=64")),
            "preferences" => {
                Value::from(r#"{"theme":"dark","notify":{"dm":true,"mentions":true}}"#)
            }
            "createdAt" | "updatedAt" | "lastSeenAt" => Value::Int(1_759_000_000_000 + row as i64),
            "isActive" => Value::Bool(true),
            "isBot" => Value::Bool(false),
            "role" => Value::from("member"),
            "timezone" => Value::from("Asia/Kolkata"),
            "workspaceId" => Value::from("6642623f-cca7-43ad-9a6b-5e49c33226b4"),
            _ => Value::from(format!("value {row}")),
        }
    };
    let rows_on = |schema: &Arc<RowSchema>| -> Vec<DataFrameRow> {
        (0..ROWS)
            .map(|row| {
                let values = schema
                    .names()
                    .iter()
                    .map(|c| cell(c.as_str(), row))
                    .collect();
                DataFrameRow::from(RowData::with_schema(schema.clone(), values))
            })
            .collect()
    };
    let looked_up = rows_on(&RowSchema::new(layout.names().iter().cloned()));
    let planned = rows_on(&layout);
    let time = |label: &str, run: &mut dyn FnMut()| {
        let mut runs: Vec<f64> = (0..15)
            .map(|_| {
                let started = Instant::now();
                run();
                started.elapsed().as_secs_f64() * 1_000.0
            })
            .collect();
        runs.sort_by(f64::total_cmp);
        println!(
            "{label:44} median {:6.2} ms  min {:6.2} ms",
            runs[7], runs[0]
        );
    };
    let mut sink = 0usize;
    time("write_put, column by column (before)", &mut || {
        for row in &looked_up {
            let mut out = Vec::with_capacity(256);
            wire::write_put(&mut out, &table, row);
            sink += out.len();
        }
    });
    time("write_put from the table plan", &mut || {
        for row in &planned {
            let mut out = Vec::with_capacity(256);
            wire::write_put(&mut out, &table, row);
            sink += out.len();
        }
    });
    let catalog = Catalog::new(vec![table.clone()]);
    let name = TableName::from("users");
    let stats = Stats::new();
    let patches: Vec<Patch<'_>> = planned.iter().map(|row| Patch::Put(&name, row)).collect();
    build_poke(&catalog, &stats, 500, "1", None, "01", Vec::new(), &patches);
    time("build_poke, rows already sent (cache hits)", &mut || {
        let (frames, _, _) =
            build_poke(&catalog, &stats, 500, "1", None, "01", Vec::new(), &patches);
        sink += frames.len();
    });
    let fresh: Vec<Vec<DataFrameRow>> = (0..15)
        .map(|_| {
            planned
                .iter()
                .map(|row| {
                    let values = row.data.values().cloned().collect();
                    DataFrameRow::from(RowData::with_schema(layout.clone(), values))
                })
                .collect()
        })
        .collect();
    let mut fresh = fresh.into_iter();
    let mut sent: Vec<Vec<DataFrameRow>> = Vec::new();
    time("build_poke, rows never sent (plan + fill)", &mut || {
        let rows = fresh.next().unwrap();
        let patches: Vec<Patch<'_>> = rows.iter().map(|row| Patch::Put(&name, row)).collect();
        let (frames, _, _) =
            build_poke(&catalog, &stats, 500, "1", None, "01", Vec::new(), &patches);
        sink += frames.len();
        drop(patches);
        sent.push(rows);
    });
    println!("({sink} bytes and frames, so nothing is optimised away)");
}

/// What a population of clients connecting costs the group thread,
/// through the real thread (`Groups`): 400 client groups, one tab each,
/// each registering a startup set over row images the engine shares
/// between subscriptions, as it does:
/// - `getUsersV2`: the workspace's 5 526 users, the same images for
///   every group;
/// - `userChannels`: 250 of 1 200 channels, overlapping between groups;
/// - `channelConversations` x 10: a page of 50 messages in each of ten
///   of the group's channels, overlapping where groups share channels;
/// - 15 small per-user queries of 3 rows each, every group its own.
///
/// Two arrivals: staggered (one group after another, every query
/// landing and flushing on its own, the steady state) and a storm
/// (25 groups' registrations landing in each flush, a deploy's
/// reconnects). Prints the time the thread spent and the rows
/// serialized and reused, and a checksum of every frame sent so two
/// builds can be compared byte for byte. Run with
/// `cargo test --release --lib connect_storm_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn connect_storm_cost() {
    use crate::model::{
        DbColumn, DbTable, Order, OrderBy, RowSchema, SingleTableReadQuery, ValueType, Where,
    };
    const GROUPS: usize = 400;
    const USERS: usize = 5_526;
    const CHANNELS: usize = 1_200;
    const PER_PAGE: usize = 50;
    /// Rows a query shows: each row's key and the engine's image.
    type Shown = Vec<(DataFrameKey, DataFrameRow)>;

    fn table(name: &str, columns: &[(&str, ValueType)]) -> DbTable {
        DbTable::new(
            name,
            ["id"],
            columns
                .iter()
                .map(|(column, kind)| DbColumn::new(*column, kind.clone()))
                .collect(),
        )
    }
    let mut user_columns: Vec<(&str, ValueType)> = vec![
        ("id", ValueType::String),
        ("email", ValueType::String),
        ("name", ValueType::String),
        ("avatarUrl", ValueType::String),
        ("preferences", ValueType::Json),
        ("createdAt", ValueType::Timestamp),
        ("updatedAt", ValueType::Timestamp),
        ("lastSeenAt", ValueType::Timestamp),
        ("isActive", ValueType::Bool),
        ("isBot", ValueType::Bool),
        ("role", ValueType::String),
        ("timezone", ValueType::String),
        ("workspaceId", ValueType::String),
    ];
    let extras: Vec<String> = (0..7).map(|n| format!("field{n}")).collect();
    for extra in &extras {
        user_columns.push((extra.as_str(), ValueType::String));
    }
    let users = table("users", &user_columns);
    let channels = table(
        "channels",
        &[
            ("id", ValueType::String),
            ("workspaceId", ValueType::String),
            ("name", ValueType::String),
            ("description", ValueType::String),
            ("visibility", ValueType::String),
            ("type", ValueType::String),
            ("createdAt", ValueType::Timestamp),
            ("updatedAt", ValueType::Timestamp),
            ("createdBy", ValueType::String),
            ("isArchived", ValueType::Bool),
            ("lastMessageAt", ValueType::Timestamp),
            ("metadata", ValueType::Json),
        ],
    );
    let messages = table(
        "messages",
        &[
            ("id", ValueType::String),
            ("channelId", ValueType::String),
            ("conversationId", ValueType::String),
            ("senderId", ValueType::String),
            ("content", ValueType::String),
            ("type", ValueType::String),
            ("createdAt", ValueType::Timestamp),
            ("updatedAt", ValueType::Timestamp),
            ("editedAt", ValueType::Timestamp),
            ("isDeleted", ValueType::Bool),
            ("reactions", ValueType::Json),
            ("attachments", ValueType::Json),
            ("threadCount", ValueType::Int),
        ],
    );
    let items = table(
        "items",
        &[
            ("id", ValueType::String),
            ("userId", ValueType::String),
            ("kind", ValueType::String),
            ("value", ValueType::String),
            ("updatedAt", ValueType::Timestamp),
        ],
    );
    fn image(
        layout: &Arc<RowSchema>,
        cell: impl Fn(&str) -> Value,
    ) -> (DataFrameKey, DataFrameRow) {
        let values: Vec<Value> = layout.names().iter().map(|c| cell(c.as_str())).collect();
        let key = DataFrameKey::from(HashMap::from([(ColumnName::from("id"), values[0].clone())]));
        (
            key,
            DataFrameRow::from(RowData::with_schema(layout.clone(), values)),
        )
    }
    let t0 = 1_759_000_000_000i64;
    // The engine's images, built afresh for every run: a new pod's
    // rows, nothing sent yet.
    let build = || {
        let user_rows: Shown = (0..USERS)
            .map(|n| {
                image(users.row_schema(), |c| match c {
                    "id" => Value::from(format!("u{n:08}x7f3kq2")),
                    "email" => Value::from(format!("person.{n}@example.com")),
                    "name" => Value::from(format!("Person Number {n}")),
                    "avatarUrl" => Value::from(format!("https://cdn.example.com/a/{n}.png?s=64")),
                    "preferences" => Value::from(r#"{"theme":"dark","notify":{"dm":true}}"#),
                    "createdAt" | "updatedAt" | "lastSeenAt" => Value::Int(t0 + n as i64),
                    "isActive" => Value::Bool(true),
                    "isBot" => Value::Bool(false),
                    "role" => Value::from("member"),
                    "timezone" => Value::from("Asia/Kolkata"),
                    "workspaceId" => Value::from("6642623f-cca7-43ad-9a6b-5e49c33226b4"),
                    _ => Value::from(format!("value {n}")),
                })
            })
            .collect();
        let channel_rows: Shown = (0..CHANNELS)
            .map(|n| {
                image(channels.row_schema(), |c| match c {
                    "id" => Value::from(format!("c{n:06}")),
                    "workspaceId" => Value::from("6642623f-cca7-43ad-9a6b-5e49c33226b4"),
                    "name" => Value::from(format!("team-channel-{n}")),
                    "description" => Value::from(format!("Discussion for \"area {n}\"")),
                    "visibility" => Value::from(if n % 4 == 0 { "private" } else { "public" }),
                    "type" => Value::from("channel"),
                    "createdAt" | "updatedAt" | "lastMessageAt" => Value::Int(t0 + n as i64),
                    "createdBy" => Value::from(format!("u{:08}x7f3kq2", n % USERS)),
                    "isArchived" => Value::Bool(false),
                    _ => Value::from(r#"{"pinned":[],"topic":"general"}"#),
                })
            })
            .collect();
        let message_rows: Shown = (0..CHANNELS * PER_PAGE)
            .map(|n| {
                image(messages.row_schema(), |c| match c {
                    "id" => Value::from(format!("m{n:08}")),
                    "channelId" => Value::from(format!("c{:06}", n / PER_PAGE)),
                    "conversationId" => Value::from(format!("v{:07}", n / 5)),
                    "senderId" => Value::from(format!("u{:08}x7f3kq2", n % USERS)),
                    "content" => Value::from(format!(
                        "Message {n}: the deploy finished, see \"notes\" for the details\nthanks"
                    )),
                    "type" => Value::from("text"),
                    "createdAt" | "updatedAt" => Value::Int(t0 + n as i64),
                    "editedAt" => Value::Null,
                    "isDeleted" => Value::Bool(false),
                    "reactions" => Value::from(r#"{"+1":["u1","u2"]}"#),
                    "attachments" => Value::from("[]"),
                    _ => Value::Int((n % 7) as i64),
                })
            })
            .collect();
        (user_rows, channel_rows, message_rows)
    };

    let vars: HashMap<&str, &str> = HashMap::from([
        ("STREAMGRES_PG_DSN", "postgresql://none/none"),
        ("STREAMGRES_MASTER_PG_DSN", "postgresql://none/none"),
        ("STREAMGRES_QUERY_URL", "http://none/query"),
        ("STREAMGRES_MUTATE_URL", "http://none/push"),
    ]);
    let config = Config::from_lookup(|name| vars.get(name).map(|v| (*v).to_owned()))
        .expect("a configuration");
    let catalog = Catalog::new([
        users.clone(),
        channels.clone(),
        messages.clone(),
        items.clone(),
    ]);

    // One group's startup set: (hash, table, the rows it shows).
    let startup = |g: usize,
                   user_rows: &[(DataFrameKey, DataFrameRow)],
                   channel_rows: &[(DataFrameKey, DataFrameRow)],
                   message_rows: &[(DataFrameKey, DataFrameRow)]|
     -> Vec<(String, &'static str, Shown)> {
        let mut set = vec![("getUsersV2".to_owned(), "users", user_rows.to_vec())];
        let mine: Vec<usize> = (0..250).map(|i| (g * 37 + i * 5) % CHANNELS).collect();
        set.push((
            "userChannels".to_owned(),
            "channels",
            mine.iter().map(|c| channel_rows[*c].clone()).collect(),
        ));
        for c in &mine[..10] {
            set.push((
                format!("channelConversations-{c}"),
                "messages",
                message_rows[c * PER_PAGE..(c + 1) * PER_PAGE].to_vec(),
            ));
        }
        for q in 0..15 {
            let rows = (0..3)
                .map(|r| {
                    image(items.row_schema(), |c| match c {
                        "id" => Value::from(format!("i-{g}-{q}-{r}")),
                        "userId" => Value::from(format!("u{g:08}x7f3kq2")),
                        "kind" => Value::from(format!("kind{q}")),
                        "value" => Value::from(format!("setting {q} of user {g}")),
                        _ => Value::Int(t0),
                    })
                })
                .collect();
            set.push((format!("userItems{q}"), "items", rows));
        }
        set
    };

    let run = |per_flush: usize| {
        let (user_rows, channel_rows, message_rows) = build();
        let stats = Stats::shared();
        let (outbox, mut commands) = mpsc::unbounded_channel();
        let (requests, _requests_rx) = mpsc::channel(16);
        let mut core = Groups {
            clients_table: TableName::from(config.clients_table().as_str()),
            mutations_table: TableName::from(config.mutations_table().as_str()),
            config: Arc::new(config.clone()),
            catalog: Arc::new(CatalogHandle::new(catalog.clone())),
            shard: 0,
            stats: stats.clone(),
            oldest: None,
            commands: outbox,
            requests,
            ready: true,
            readiness: watch::channel(true).0,
            backlog: Vec::new(),
            groups: HashMap::new(),
            by_sub: HashMap::new(),
            awaiting: HashMap::new(),
            pending: HashMap::new(),
            lmid_changes: HashMap::new(),
            result_changes: HashMap::new(),
            dirty: HashSet::new(),
            next_poke: 1,
            next_generation: 0,
        };
        let mut thread_time = Duration::ZERO;
        let mut flush_time = Duration::ZERO;
        let (mut bytes, mut checksum, mut pokes) = (0usize, 0u64, 0usize);
        let mut drain = |tab: &mut mpsc::UnboundedReceiver<Outbound>| {
            while let Ok(outbound) = tab.try_recv() {
                if let Outbound::Poke { frames, .. } = outbound {
                    pokes += 1;
                    let mut hash = 0xcbf2_9ce4_8422_2325u64;
                    for frame in frames.iter() {
                        bytes += frame.len();
                        for byte in frame.iter() {
                            hash = (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
                        }
                    }
                    checksum = checksum.wrapping_add(hash);
                }
            }
        };
        let batch = per_flush.max(1);
        for first in (0..GROUPS).step_by(batch) {
            let members: Vec<usize> = (first..(first + batch).min(GROUPS)).collect();
            let mut tabs = Vec::new();
            let mut landing: Vec<(u64, SubId, &'static str, Shown)> = Vec::new();
            for g in &members {
                let group = format!("group-{g}");
                let (sink, frames) = mpsc::unbounded_channel();
                let started = Instant::now();
                let reply = core.connect(
                    &group,
                    format!("ws-{g}"),
                    Socket {
                        client: format!("client-{g}"),
                        sink,
                    },
                    None,
                    Vec::new(),
                    Vec::new(),
                );
                thread_time += started.elapsed();
                assert!(matches!(reply, ConnectReply::Accepted));
                tabs.push(frames);
                for (q, (hash, table, rows)) in
                    startup(*g, &user_rows, &channel_rows, &message_rows)
                        .into_iter()
                        .enumerate()
                {
                    let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
                        table,
                        Where::AND(Vec::new()),
                        OrderBy::new("id", Order::ASC),
                        u32::MAX,
                    ));
                    let started = Instant::now();
                    core.desired(
                        &group,
                        &format!("client-{g}"),
                        vec![DesiredOp::Put {
                            hash: hash.clone(),
                            name: hash,
                            ttl: None,
                            planned: Some(Ok(Box::new(Translated {
                                query,
                                hidden: HashSet::new(),
                                uncursored: None,
                            }))),
                        }],
                    );
                    thread_time += started.elapsed();
                    let token = loop {
                        match commands.try_recv().expect("a registration is sent") {
                            Command::Register { token, .. } => break token,
                            _ => continue,
                        }
                    };
                    let sub = SubId((g * 100 + q) as u64);
                    landing.push((token, sub, table, rows));
                    if per_flush == 0 {
                        let (token, sub, table, rows) = landing.pop().unwrap();
                        let started = Instant::now();
                        core.event(Event::Registered {
                            token,
                            sub,
                            updates: deltas(table, sub, rows),
                            reads: 1,
                        });
                        core.event(Event::Hydrated(vec![sub]));
                        let flushing = Instant::now();
                        core.flush();
                        flush_time += flushing.elapsed();
                        thread_time += started.elapsed();
                        drain(tabs.last_mut().unwrap());
                    }
                }
            }
            if per_flush > 0 {
                let started = Instant::now();
                let mut hydrated = Vec::new();
                for (token, sub, table, rows) in landing {
                    core.event(Event::Registered {
                        token,
                        sub,
                        updates: deltas(table, sub, rows),
                        reads: 1,
                    });
                    hydrated.push(sub);
                }
                core.event(Event::Hydrated(hydrated));
                let flushing = Instant::now();
                core.flush();
                flush_time += flushing.elapsed();
                thread_time += started.elapsed();
                for tab in &mut tabs {
                    drain(tab);
                }
            }
        }
        (
            thread_time,
            flush_time,
            stats.rows_serialized.load(Ordering::Relaxed),
            stats.rows_shared.load(Ordering::Relaxed),
            pokes,
            bytes,
            checksum,
        )
    };
    fn deltas(table: &str, sub: SubId, rows: Shown) -> Vec<Delta> {
        rows.into_iter()
            .map(|(key, image)| Delta {
                table: TableName::from(table),
                op: DataFrameOperation::Add(key, image),
                audiences: vec![crate::ivm::Audience {
                    part: QueryPart::main(),
                    subs: crate::ivm::Subs::One(sub),
                }],
            })
            .collect()
    }

    on_local(|| {
        for (label, per_flush) in [
            ("staggered (a flush per query, one group at a time)", 0usize),
            ("storm (25 groups' registrations in each flush)", 25),
        ] {
            let mut runs = Vec::new();
            for _ in 0..3 {
                runs.push(run(per_flush));
            }
            runs.sort_by_key(|run| run.0);
            let (thread, flush, serialized, shared, pokes, bytes, checksum) = runs[1];
            println!(
                "STORM {label}: thread {:7.1} ms, of which flush {:7.1} ms | rows serialized {serialized:>9}, reused {shared:>9} | {pokes} pokes, {:.1} MB, checksum {checksum:016x}",
                thread.as_secs_f64() * 1e3,
                flush.as_secs_f64() * 1e3,
                bytes as f64 / 1e6
            );
        }
    });
}

/// One hour of prod's traffic through the real group threads, at
/// the rates prod showed over its 36 h on streamgres (2026-10-03 16:28
/// to 10-05 04:48 UTC): 4 group threads; 700 client groups already
/// there, their rows already sent (a warm-up, not measured); then, in
/// the hour, 162 new groups each hydrating a startup set (5 876 groups
/// opened in the run), 5 500 pages hydrated by navigation (5 680
/// hydrations an hour), messages written into channels whose pages
/// groups hold, and a few user rows updated, sent to every group.
/// Connects that resume from a cookie are left out: they replay
/// frames already built and serialize nothing. Each event lands and
/// flushes on its own, as prod's 19 900 flushes an hour did. Prints
/// the threads' flush time, the rows serialized and reused, the time
/// a new group's startup set and a page spend in flushes, and a
/// checksum of every frame. Run with
/// `cargo test --release --lib prod_hour_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn prod_hour_cost() {
    use crate::model::{
        DbColumn, DbTable, Order, OrderBy, RowSchema, SingleTableReadQuery, ValueType, Where,
    };
    const SHARDS: usize = 4;
    const STANDING: usize = 700;
    const WARM_PAGES: usize = 2_000;
    const NEW: usize = 162;
    const PAGES: usize = 5_500;
    const INSERTS: usize = 600;
    const USER_UPDATES: usize = 5;
    const USERS: usize = 5_526;
    const CHANNELS: usize = 1_200;
    const PER_PAGE: usize = 50;
    /// Rows a query shows: each row's key and the engine's image.
    type Shown = Vec<(DataFrameKey, DataFrameRow)>;

    /// What one group thread is handed, in order.
    enum Step {
        /// A new group connects and hydrates its startup set, one
        /// query after another: (sub, hash, table, rows).
        Open(usize, Vec<(SubId, String, &'static str, Shown)>),
        /// A group hydrates one more page.
        Page(usize, SubId, String, Shown),
        /// A write lands for some of this thread's groups.
        Land(Vec<usize>, Vec<Delta>),
    }

    fn table(name: &str, columns: &[(&str, ValueType)]) -> DbTable {
        DbTable::new(
            name,
            ["id"],
            columns
                .iter()
                .map(|(column, kind)| DbColumn::new(*column, kind.clone()))
                .collect(),
        )
    }
    let mut user_columns: Vec<(&str, ValueType)> = vec![
        ("id", ValueType::String),
        ("email", ValueType::String),
        ("name", ValueType::String),
        ("avatarUrl", ValueType::String),
        ("preferences", ValueType::Json),
        ("createdAt", ValueType::Timestamp),
        ("updatedAt", ValueType::Timestamp),
        ("lastSeenAt", ValueType::Timestamp),
        ("isActive", ValueType::Bool),
        ("isBot", ValueType::Bool),
        ("role", ValueType::String),
        ("timezone", ValueType::String),
        ("workspaceId", ValueType::String),
    ];
    let extras: Vec<String> = (0..7).map(|n| format!("field{n}")).collect();
    for extra in &extras {
        user_columns.push((extra.as_str(), ValueType::String));
    }
    let users = table("users", &user_columns);
    let channels = table(
        "channels",
        &[
            ("id", ValueType::String),
            ("workspaceId", ValueType::String),
            ("name", ValueType::String),
            ("description", ValueType::String),
            ("visibility", ValueType::String),
            ("type", ValueType::String),
            ("createdAt", ValueType::Timestamp),
            ("updatedAt", ValueType::Timestamp),
            ("createdBy", ValueType::String),
            ("isArchived", ValueType::Bool),
            ("lastMessageAt", ValueType::Timestamp),
            ("metadata", ValueType::Json),
        ],
    );
    let messages = table(
        "messages",
        &[
            ("id", ValueType::String),
            ("channelId", ValueType::String),
            ("conversationId", ValueType::String),
            ("senderId", ValueType::String),
            ("content", ValueType::String),
            ("type", ValueType::String),
            ("createdAt", ValueType::Timestamp),
            ("updatedAt", ValueType::Timestamp),
            ("editedAt", ValueType::Timestamp),
            ("isDeleted", ValueType::Bool),
            ("reactions", ValueType::Json),
            ("attachments", ValueType::Json),
            ("threadCount", ValueType::Int),
        ],
    );
    let items = table(
        "items",
        &[
            ("id", ValueType::String),
            ("userId", ValueType::String),
            ("kind", ValueType::String),
            ("value", ValueType::String),
            ("updatedAt", ValueType::Timestamp),
        ],
    );
    fn image(
        layout: &Arc<RowSchema>,
        cell: impl Fn(&str) -> Value,
    ) -> (DataFrameKey, DataFrameRow) {
        let values: Vec<Value> = layout.names().iter().map(|c| cell(c.as_str())).collect();
        let key = DataFrameKey::from(HashMap::from([(ColumnName::from("id"), values[0].clone())]));
        (
            key,
            DataFrameRow::from(RowData::with_schema(layout.clone(), values)),
        )
    }
    let t0 = 1_759_000_000_000i64;
    let user = |n: usize, seen: i64| {
        image(users.row_schema(), |c| match c {
            "id" => Value::from(format!("u{n:08}x7f3kq2")),
            "email" => Value::from(format!("person.{n}@example.com")),
            "name" => Value::from(format!("Person Number {n}")),
            "avatarUrl" => Value::from(format!("https://cdn.example.com/a/{n}.png?s=64")),
            "preferences" => Value::from(r#"{"theme":"dark","notify":{"dm":true}}"#),
            "createdAt" | "updatedAt" => Value::Int(t0 + n as i64),
            "lastSeenAt" => Value::Int(t0 + seen),
            "isActive" => Value::Bool(true),
            "isBot" => Value::Bool(false),
            "role" => Value::from("member"),
            "timezone" => Value::from("Asia/Kolkata"),
            "workspaceId" => Value::from("6642623f-cca7-43ad-9a6b-5e49c33226b4"),
            _ => Value::from(format!("value {n}")),
        })
    };
    let message = |n: usize, channel: usize| {
        image(messages.row_schema(), |c| match c {
            "id" => Value::from(format!("m{n:08}")),
            "channelId" => Value::from(format!("c{channel:06}")),
            "conversationId" => Value::from(format!("v{:07}", n / 5)),
            "senderId" => Value::from(format!("u{:08}x7f3kq2", n % USERS)),
            "content" => Value::from(format!(
                "Message {n}: the deploy finished, see \"notes\" for the details\nthanks"
            )),
            "type" => Value::from("text"),
            "createdAt" | "updatedAt" => Value::Int(t0 + n as i64),
            "editedAt" => Value::Null,
            "isDeleted" => Value::Bool(false),
            "reactions" => Value::from(r#"{"+1":["u1","u2"]}"#),
            "attachments" => Value::from("[]"),
            _ => Value::Int((n % 7) as i64),
        })
    };
    fn deltas(table: &str, sub: SubId, rows: &Shown) -> Vec<Delta> {
        rows.iter()
            .map(|(key, image)| Delta {
                table: TableName::from(table),
                op: DataFrameOperation::Add(key.clone(), image.clone()),
                audiences: vec![crate::ivm::Audience {
                    part: QueryPart::main(),
                    subs: crate::ivm::Subs::One(sub),
                }],
            })
            .collect()
    }

    // The engine side: every image, and every step of the hour, made
    // up front with a fixed seed, so two builds replay the same hour.
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    // Channel popularity: Zipf over the channels (a few busy ones).
    let weight: Vec<f64> = (0..CHANNELS)
        .map(|rank| 1.0 / ((rank + 1) as f64).powf(0.9))
        .collect();
    let mut user_rows: Shown = (0..USERS).map(|n| user(n, 0)).collect();
    let channel_rows: Shown = (0..CHANNELS)
        .map(|n| {
            image(channels.row_schema(), |c| match c {
                "id" => Value::from(format!("c{n:06}")),
                "workspaceId" => Value::from("6642623f-cca7-43ad-9a6b-5e49c33226b4"),
                "name" => Value::from(format!("team-channel-{n}")),
                "description" => Value::from(format!("Discussion for \"area {n}\"")),
                "visibility" => Value::from(if n % 4 == 0 { "private" } else { "public" }),
                "type" => Value::from("channel"),
                "createdAt" | "updatedAt" | "lastMessageAt" => Value::Int(t0 + n as i64),
                "createdBy" => Value::from(format!("u{:08}x7f3kq2", n % USERS)),
                "isArchived" => Value::Bool(false),
                _ => Value::from(r#"{"pinned":[],"topic":"general"}"#),
            })
        })
        .collect();
    let mut written = 0usize;
    let mut channel_messages: Vec<Shown> = (0..CHANNELS)
        .map(|c| {
            (0..PER_PAGE)
                .map(|_| {
                    written += 1;
                    message(written, c)
                })
                .collect()
        })
        .collect();
    let mine = |g: usize| -> Vec<usize> { (0..250).map(|i| (g * 37 + i * 5) % CHANNELS).collect() };
    let latest = |messages: &Shown| -> Shown { messages[messages.len() - PER_PAGE..].to_vec() };

    let mut warm: Vec<Vec<Step>> = (0..SHARDS).map(|_| Vec::new()).collect();
    let mut hour: Vec<Vec<Step>> = (0..SHARDS).map(|_| Vec::new()).collect();
    let mut next_sub = 1u64;
    let mut opened: Vec<usize> = Vec::new();
    let mut users_sub: HashMap<usize, SubId> = HashMap::new();
    let mut page_subs: Vec<Vec<(usize, SubId)>> = vec![Vec::new(); CHANNELS];
    let mut sub = || {
        next_sub += 1;
        SubId(next_sub)
    };
    // Pick one of the group's channels, the busy ones more often.
    let pick = |g: usize, roll: u64| -> usize {
        let channels = mine(g);
        let total: f64 = channels.iter().map(|c| weight[*c]).sum();
        let mut at = (roll % 1_000_000) as f64 / 1_000_000.0 * total;
        for c in &channels {
            at -= weight[*c];
            if at <= 0.0 {
                return *c;
            }
        }
        channels[channels.len() - 1]
    };
    let open = |g: usize,
                steps: &mut [Vec<Step>],
                user_rows: &Shown,
                channel_messages: &[Shown],
                opened: &mut Vec<usize>,
                users_sub: &mut HashMap<usize, SubId>,
                page_subs: &mut [Vec<(usize, SubId)>],
                sub: &mut dyn FnMut() -> SubId| {
        let mut set = Vec::new();
        let s = sub();
        users_sub.insert(g, s);
        set.push((s, "getUsersV2".to_owned(), "users", user_rows.clone()));
        let channels = mine(g);
        set.push((
            sub(),
            "userChannels".to_owned(),
            "channels",
            channels.iter().map(|c| channel_rows[*c].clone()).collect(),
        ));
        for c in &channels[..10] {
            let s = sub();
            page_subs[*c].push((g, s));
            set.push((
                s,
                format!("channelConversations-{c}"),
                "messages",
                latest(&channel_messages[*c]),
            ));
        }
        for q in 0..15 {
            let rows = (0..3)
                .map(|r| {
                    image(items.row_schema(), |c| match c {
                        "id" => Value::from(format!("i-{g}-{q}-{r}")),
                        "userId" => Value::from(format!("u{g:08}x7f3kq2")),
                        "kind" => Value::from(format!("kind{q}")),
                        "value" => Value::from(format!("setting {q} of user {g}")),
                        _ => Value::Int(t0),
                    })
                })
                .collect();
            set.push((sub(), format!("userItems{q}"), "items", rows));
        }
        opened.push(g);
        steps[g % SHARDS].push(Step::Open(g, set));
    };
    for g in 0..STANDING {
        open(
            g,
            &mut warm,
            &user_rows,
            &channel_messages,
            &mut opened,
            &mut users_sub,
            &mut page_subs,
            &mut sub,
        );
    }
    for _ in 0..WARM_PAGES {
        let g = opened[(next() % opened.len() as u64) as usize];
        // A page the group does not hold yet (one it holds registers
        // nothing new).
        let c = (0..20)
            .map(|_| pick(g, next()))
            .find(|c| !page_subs[*c].iter().any(|(holder, _)| *holder == g))
            .or_else(|| {
                mine(g)
                    .into_iter()
                    .find(|c| !page_subs[*c].iter().any(|(holder, _)| *holder == g))
            })
            .expect("a channel whose page the group does not hold");
        let s = sub();
        page_subs[c].push((g, s));
        warm[g % SHARDS].push(Step::Page(
            g,
            s,
            format!("channelConversations-{c}"),
            latest(&channel_messages[c]),
        ));
    }
    // The hour, its steps interleaved in proportion.
    let total = NEW + PAGES + INSERTS + USER_UPDATES;
    let mut left = [NEW, PAGES, INSERTS, USER_UPDATES];
    for _ in 0..total {
        let mut roll = next() % left.iter().sum::<usize>() as u64;
        let mut kind = 0;
        while roll >= left[kind] as u64 {
            roll -= left[kind] as u64;
            kind += 1;
        }
        left[kind] -= 1;
        match kind {
            0 => {
                let g = STANDING + (NEW - left[0] - 1);
                open(
                    g,
                    &mut hour,
                    &user_rows,
                    &channel_messages,
                    &mut opened,
                    &mut users_sub,
                    &mut page_subs,
                    &mut sub,
                );
            }
            1 => {
                let g = opened[(next() % opened.len() as u64) as usize];
                let c = (0..20)
                    .map(|_| pick(g, next()))
                    .find(|c| !page_subs[*c].iter().any(|(holder, _)| *holder == g))
                    .or_else(|| {
                        mine(g)
                            .into_iter()
                            .find(|c| !page_subs[*c].iter().any(|(holder, _)| *holder == g))
                    })
                    .expect("a channel whose page the group does not hold");
                let s = sub();
                page_subs[c].push((g, s));
                hour[g % SHARDS].push(Step::Page(
                    g,
                    s,
                    format!("channelConversations-{c}"),
                    latest(&channel_messages[c]),
                ));
            }
            2 => {
                // A message in a channel chosen by popularity.
                let total: f64 = weight.iter().sum();
                let mut at = (next() % 1_000_000) as f64 / 1_000_000.0 * total;
                let mut c = CHANNELS - 1;
                for (index, w) in weight.iter().enumerate() {
                    at -= w;
                    if at <= 0.0 {
                        c = index;
                        break;
                    }
                }
                written += 1;
                let (key, image) = message(written, c);
                channel_messages[c].push((key.clone(), image.clone()));
                let mut per_shard: Vec<(Vec<usize>, Vec<Delta>)> =
                    (0..SHARDS).map(|_| (Vec::new(), Vec::new())).collect();
                for (g, s) in &page_subs[c] {
                    let (groups, deltas) = &mut per_shard[g % SHARDS];
                    groups.push(*g);
                    deltas.push(Delta {
                        table: TableName::from("messages"),
                        op: DataFrameOperation::Add(key.clone(), image.clone()),
                        audiences: vec![crate::ivm::Audience {
                            part: QueryPart::main(),
                            subs: crate::ivm::Subs::One(*s),
                        }],
                    });
                }
                for (shard, (groups, deltas)) in per_shard.into_iter().enumerate() {
                    if !deltas.is_empty() {
                        hour[shard].push(Step::Land(groups, deltas));
                    }
                }
            }
            _ => {
                // A user's row changes; every group holds the users list.
                let n = (next() % USERS as u64) as usize;
                let (key, old) = user_rows[n].clone();
                let (_, new) = user(n, 1 + left[3] as i64);
                user_rows[n] = (key.clone(), new.clone());
                let mut per_shard: Vec<(Vec<usize>, Vec<Delta>)> =
                    (0..SHARDS).map(|_| (Vec::new(), Vec::new())).collect();
                for g in &opened {
                    let s = users_sub[g];
                    let (groups, deltas) = &mut per_shard[g % SHARDS];
                    groups.push(*g);
                    for op in [
                        DataFrameOperation::Delete(key.clone(), old.clone()),
                        DataFrameOperation::Add(key.clone(), new.clone()),
                    ] {
                        deltas.push(Delta {
                            table: TableName::from("users"),
                            op,
                            audiences: vec![crate::ivm::Audience {
                                part: QueryPart::main(),
                                subs: crate::ivm::Subs::One(s),
                            }],
                        });
                    }
                }
                for (shard, (groups, deltas)) in per_shard.into_iter().enumerate() {
                    if !deltas.is_empty() {
                        hour[shard].push(Step::Land(groups, deltas));
                    }
                }
            }
        }
    }

    let vars: HashMap<&str, &str> = HashMap::from([
        ("STREAMGRES_PG_DSN", "postgresql://none/none"),
        ("STREAMGRES_MASTER_PG_DSN", "postgresql://none/none"),
        ("STREAMGRES_QUERY_URL", "http://none/query"),
        ("STREAMGRES_MUTATE_URL", "http://none/push"),
    ]);
    let config = Config::from_lookup(|name| vars.get(name).map(|v| (*v).to_owned()))
        .expect("a configuration");
    let catalog = Catalog::new([
        users.clone(),
        channels.clone(),
        messages.clone(),
        items.clone(),
    ]);

    /// What one thread measured over the hour.
    #[derive(Default)]
    struct Measured {
        flush: Duration,
        serialized: u64,
        reused: u64,
        pokes: usize,
        bytes: usize,
        checksum: u64,
        opens: Vec<f64>,
        pages: Vec<f64>,
    }
    let replay = |shard: usize, warm: &[Step], hour: &[Step]| -> Measured {
        on_local(|| {
            let stats = Stats::shared();
            let (outbox, mut commands) = mpsc::unbounded_channel();
            let (requests, _requests_rx) = mpsc::channel(16);
            let mut core = Groups {
                clients_table: TableName::from(config.clients_table().as_str()),
                mutations_table: TableName::from(config.mutations_table().as_str()),
                config: Arc::new(config.clone()),
                catalog: Arc::new(CatalogHandle::new(catalog.clone())),
                shard,
                stats: stats.clone(),
                oldest: None,
                commands: outbox,
                requests,
                ready: true,
                readiness: watch::channel(true).0,
                backlog: Vec::new(),
                groups: HashMap::new(),
                by_sub: HashMap::new(),
                awaiting: HashMap::new(),
                pending: HashMap::new(),
                lmid_changes: HashMap::new(),
                result_changes: HashMap::new(),
                dirty: HashSet::new(),
                next_poke: 1,
                next_generation: 0,
            };
            let mut tabs: HashMap<usize, mpsc::UnboundedReceiver<Outbound>> = HashMap::new();
            let mut out = Measured::default();
            let drain =
                |tab: &mut mpsc::UnboundedReceiver<Outbound>, out: &mut Measured, count: bool| {
                    while let Ok(outbound) = tab.try_recv() {
                        if let (Outbound::Poke { frames, .. }, true) = (outbound, count) {
                            out.pokes += 1;
                            let mut hash = 0xcbf2_9ce4_8422_2325u64;
                            for frame in frames.iter() {
                                out.bytes += frame.len();
                                for byte in frame.iter() {
                                    hash = (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3);
                                }
                            }
                            out.checksum = out.checksum.wrapping_add(hash);
                        }
                    }
                };
            let mut register = |core: &mut Groups,
                                g: usize,
                                sub: SubId,
                                hash: &str,
                                table: &'static str,
                                rows: &Shown|
             -> Duration {
                let query = MultiTableReadQuery::single(SingleTableReadQuery::new(
                    table,
                    Where::AND(Vec::new()),
                    OrderBy::new("id", Order::ASC),
                    u32::MAX,
                ));
                core.desired(
                    &format!("group-{g}"),
                    &format!("client-{g}"),
                    vec![DesiredOp::Put {
                        hash: hash.to_owned(),
                        name: hash.to_owned(),
                        ttl: None,
                        planned: Some(Ok(Box::new(Translated {
                            query,
                            hidden: HashSet::new(),
                            uncursored: None,
                        }))),
                    }],
                );
                let token = loop {
                    match commands.try_recv().expect("a registration is sent") {
                        Command::Register { token, .. } => break token,
                        _ => continue,
                    }
                };
                core.event(Event::Registered {
                    token,
                    sub,
                    updates: deltas(table, sub, rows),
                    reads: 1,
                });
                core.event(Event::Hydrated(vec![sub]));
                let started = Instant::now();
                core.flush();
                started.elapsed()
            };
            for (measured, steps) in [(false, warm), (true, hour)] {
                if measured {
                    let serialized = stats.rows_serialized.load(Ordering::Relaxed);
                    let reused = stats.rows_shared.load(Ordering::Relaxed);
                    out.serialized = 0u64.wrapping_sub(serialized);
                    out.reused = 0u64.wrapping_sub(reused);
                }
                for step in steps {
                    match step {
                        Step::Open(g, set) => {
                            let (sink, frames) = mpsc::unbounded_channel();
                            let reply = core.connect(
                                &format!("group-{g}"),
                                format!("ws-{g}"),
                                Socket {
                                    client: format!("client-{g}"),
                                    sink,
                                },
                                None,
                                Vec::new(),
                                Vec::new(),
                            );
                            assert!(matches!(reply, ConnectReply::Accepted));
                            tabs.insert(*g, frames);
                            let mut spent = Duration::ZERO;
                            for (sub, hash, table, rows) in set {
                                spent += register(&mut core, *g, *sub, hash, table, rows);
                                drain(tabs.get_mut(g).unwrap(), &mut out, measured);
                            }
                            if measured {
                                out.flush += spent;
                                out.opens.push(spent.as_secs_f64() * 1e3);
                            }
                        }
                        Step::Page(g, sub, hash, rows) => {
                            let spent = register(&mut core, *g, *sub, hash, "messages", rows);
                            drain(tabs.get_mut(g).unwrap(), &mut out, measured);
                            if measured {
                                out.flush += spent;
                                out.pages.push(spent.as_secs_f64() * 1e3);
                            }
                        }
                        Step::Land(groups, updates) => {
                            core.event(Event::Landed {
                                updates: updates.clone(),
                            });
                            let started = Instant::now();
                            core.flush();
                            let spent = started.elapsed();
                            for g in groups {
                                drain(tabs.get_mut(g).unwrap(), &mut out, measured);
                            }
                            if measured {
                                out.flush += spent;
                            }
                        }
                    }
                }
            }
            out.serialized = out
                .serialized
                .wrapping_add(stats.rows_serialized.load(Ordering::Relaxed));
            out.reused = out
                .reused
                .wrapping_add(stats.rows_shared.load(Ordering::Relaxed));
            out
        })
    };
    let measured: Vec<Measured> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..SHARDS)
            .map(|shard| {
                let (warm, hour) = (&warm[shard], &hour[shard]);
                let replay = &replay;
                scope.spawn(move || replay(shard, warm, hour))
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect()
    });
    let quantile = |values: &mut Vec<f64>, q: f64| -> f64 {
        values.sort_by(f64::total_cmp);
        values[((values.len() as f64 - 1.0) * q).round() as usize]
    };
    let mut opens: Vec<f64> = measured.iter().flat_map(|m| m.opens.clone()).collect();
    let mut pages: Vec<f64> = measured.iter().flat_map(|m| m.pages.clone()).collect();
    let flush: f64 = measured.iter().map(|m| m.flush.as_secs_f64() * 1e3).sum();
    let busiest = measured
        .iter()
        .map(|m| m.flush.as_secs_f64() * 1e3)
        .fold(0.0, f64::max);
    let checksum = measured
        .iter()
        .fold(0u64, |sum, m| sum.wrapping_add(m.checksum));
    println!(
        "HOUR flush {flush:8.1} ms over {SHARDS} threads (busiest {busiest:7.1} ms) | rows serialized {:>9}, reused {:>9} | {} pokes, {:.0} MB | checksum {checksum:016x}",
        measured.iter().map(|m| m.serialized).sum::<u64>(),
        measured.iter().map(|m| m.reused).sum::<u64>(),
        measured.iter().map(|m| m.pokes).sum::<usize>(),
        measured.iter().map(|m| m.bytes).sum::<usize>() as f64 / 1e6,
    );
    println!(
        "HOUR new group's startup set, flush time: p50 {:6.2} ms  p90 {:6.2} ms  p99 {:6.2} ms  ({} groups)",
        quantile(&mut opens, 0.5),
        quantile(&mut opens, 0.9),
        quantile(&mut opens, 0.99),
        opens.len()
    );
    println!(
        "HOUR page hydration, flush time:      p50 {:6.3} ms  p90 {:6.3} ms  p99 {:6.3} ms  ({} pages)",
        quantile(&mut pages, 0.5),
        quantile(&mut pages, 0.9),
        quantile(&mut pages, 0.99),
        pages.len()
    );
}
