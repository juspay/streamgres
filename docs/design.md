# How Streamgres works

This is for someone changing the library. How to use it is in the README and on docs.rs; why each choice was made is in [decisions.md](decisions.md).

## The idea

Every query read through Streamgres becomes a live result in memory. Postgres's change feed brings every committed write, the write is routed to the results it matches, and each result is patched by the rows that enter or leave it. No query is run again; this is incremental view maintenance.

## A read

1. `Streamgres::load_live` parses the SQL and its binds into the engine's query, a tree of single-table queries joined on equality keys (`parser`, cached by `cache::parse`).
2. If memory holds the query, ready and fresh, the rows of each table are joined, ordered, cut to the window and encoded as Postgres sends them (`compose`, `cache::rows`). The answer is kept per statement until the query's rows change.
3. If memory does not hold it, the read registers the query with the engine and waits up to `read_wait` for it to load. Past that the read fails with `Error::NotReady`. `fallback_to_postgres` sends a read to Postgres when the engine is not ready or the query is over a budget, never while its rows load.
4. On the engine thread a join is planned first (`sync::plan`): each side is sized with Postgres's estimates and the smaller side drives, so no table is read whole past the row limit.
5. The engine registers the query and asks for the rows it does not hold (`ivm`). The runtime reads them from Postgres on an exported snapshot and brings them up to the feed's position before they land (`sync::runtime`, `sync::pg`).
6. Once every part of the query has landed, the engine says the query is hydrated and memory answers it.

## A write

1. The feed thread holds the replication connection and decodes `pgoutput` into one transaction per commit (`sync::pg`).
2. The engine thread routes each write through a condition index to the queries it can match, and only those (`ivm::index`).
3. Each matched query gains, loses or changes rows; a window that loses a row refills from rows it already holds, or reads more.
4. The changes go to the cache as one event per transaction, which applies them to the held rows and moves its position.

## Threads

- The application's threads read, holding the cache's lock briefly; a read never runs engine work itself.
- The supervisor thread runs the engine on a single-threaded runtime: the planning stage, the service, and the runtime that owns the engine. It restarts the engine after a failure or a schema change and registers every kept query again.
- The feed thread decodes the change feed.
- A small runtime of its own runs storage reads, the pool and the freshness sampler.
- The reaper thread frees dropped rows, so a large release costs the engine only its bookkeeping.

## What always holds

- An answer is a state memory held exactly: never rows a read is still filling. A query settling after a change answers with its last exact rows.
- A query's answers never go back in time.
- A storage read is never ahead of the feed: it is positioned at its snapshot, and the runtime applies the writes after that position before its rows land.
- Memory answers only while it is within `max_lag` of where Postgres was a moment ago, sampled apart from the feed.
- A write costs the queries it matches, not the number of queries kept.

## One position

The runtime (`sync::runtime`) is a pure state machine: no I/O and no clock, so any interleaving of reads and writes replays in a test.

- The engine sits at one position, the commit of the last write routed into it.
- A storage read is positioned at its snapshot, at or below the engine, never above, because storage serves only snapshots the feed has already passed (`Storage::advance`).
- When a read returns, every delivered write past its snapshot that touches its rows is applied first: a delete, or a new image failing the read's filter, drops the row; a new image passing it replaces the row. What is left is exactly what the engine's position implies, and the engine adopts it without comparing anything.
- Delivered writes are kept down to the floor, the lowest position a read can still be at, which the storage reports and each read in flight holds.
- A read that cannot run yet is parked and handed out again when the stream next moves. A read that can never succeed is refused, and its subscriptions are told why.

## Reading from Postgres

- A background task keeps minting aliases: a temporary logical slot created with `EXPORT_SNAPSHOT`, whose snapshot holds exactly the commits at or below the slot's consistent point.
- A new alias becomes current only once the feed has passed its point, so every read sits at or below the engine and never ahead of it.
- A read is one round trip: `BEGIN READ ONLY; SET TRANSACTION SNAPSHOT …; SELECT …; COMMIT`, with columns cast so every result decodes alike.
- An alias lives as long as its replication connection, which stays silent because any command would discard the snapshot; kernel keepalives stop anything in between from dropping it.
- A read has a timeout, enforced by Postgres's `statement_timeout` and by the pool's own wait. Past it the read is refused by table name rather than retried against a database that is already slow.
- An error no retry can cure (SQLSTATE classes 22 and 42, except what a schema change or grant fixes) is refused; anything else, a vanished snapshot included, parks the read for the next alias.

## Sizing a join

The planner sizes each side of a join from estimates rather than counts (`sync::pg::estimate`), with one round trip of `EXPLAIN`s and a read of `pg_stats`, nothing executed.

- A count nests each inner edge as a correlated `EXISTS`, which under an `OR` Postgres cannot turn into a join, and which it estimates as holding for half the rows. So the tree is sized one table at a time, from the leaves up.
- A node alone is Postgres's estimate of its own filter.
- An inner edge is a variable: the share of the node's rows whose join value the sub's rows carry. That share comes from the column's distinct count by Yao's formula: `k` of `T` rows, `T/D` rows per value, reach `D·(1 − (1 − k/T)^(T/D))` of the `D` values.
- A node with its subs is its filter under every assignment of those variables, each weighted by its chance, so the cost is `2^n` for `n` edges (at most 8).
- A tree that cannot be sized this way, for example a join column never analyzed, is counted instead, capped at the read limit plus one.
- Answers are remembered per statement and per column for a day, asked once even when many trees want them at the same moment. A table's answers are dropped when `pg_class` shows its `reltuples` or `relpages` moved.

## The feed

- Each process streams from a permanent slot of its own. At start the slot is created, the first snapshot is minted, and then the feed opens with the slot moved up to that snapshot's point, so it streams exactly what the snapshot does not hold.
- A write is positioned at the end of its commit record, the scale the snapshots' consistent points are on.
- The position moves on a commit, and on a keepalive, which the server sends after log that held nothing for this slot. Both are confirmed back, so an idle feed holds no log.
- Every `POSITION_EVERY` the feed sends a position mark with no transaction. That is how a snapshot minted on a quiet database becomes current.
- A connection can die silently. After `SILENCE` with nothing heard, a fresh connection asks whether a walsender still holds the slot; a free slot means the feed is dead and is reopened. A server that cannot be asked proves nothing.
- A table whose shape changes stops the feed, and the engine restarts on the new schema.

## Rows and changes

- A row's identity is its primary key alone. Each table has one shared frame holding every row once, tagged with the queries that hold it.
- A change to a query's rows is an add, carrying the new image, or a delete, carrying the removed image, since consumers need the values that left.
- Changes to one key arrive in order: a row changing in place is a delete of the old image followed at once by an add of the new, and a row added and dropped within one step shows its add before its delete. Changes to different keys carry no order between them.
- An update's image is whole, except columns Postgres left out as unchanged; the engine fills those from the image it holds, or reads the row again before anyone sees it.

## Routing a write

The engine (`ivm`) keeps one frame per table, not per query. A subscription's view is the rows tagged with its id, mirrored in a held index so a view is walked in time proportional to its own size. A query identical to one already registered is served from the frame with no read; a twin whose read is still out shares that read when it lands.

A write can affect a subscription in two ways, and both are checked:

1. The new image matches the query. At registration each filter is put in disjunctive normal form, and every distinct disjunct gets one counter shared by all subscriptions that contain it. Each value the write carries is looked up in its column's value index, which returns the conditions it satisfies. Each satisfied condition bumps the counters containing it, and a counter reaching its size fires its subscribers. The cost follows the conditions matched, not the number of queries.
2. The subscription held the row before. This is found from the row's holder tags, since a delete carries no values to match.

| Matches after | Held before | Emitted |
|---|---|---|
| yes | no | add |
| yes | yes | delete old, add new (folded to one add on the way out) |
| no | yes | delete |
| no | no | nothing |

The value index files each condition by operator family, so one value reaches exactly its matches, each once:

- `=` and `IN` sit in a hash map by value, an `IN` under each member. A set past `SET_FILING_LIMIT` members is probed by membership instead.
- `<>`, `NOT IN` and `IS NOT NULL` are filed where they fail; a value matches every one not filed under it.
- `IS NULL` is filed under the `NULL` key, which nothing else uses.
- Ranges sit in an ordered map per comparison class, so incomparable types never fall inside a range.

A join edge gaining or losing a value edits its set `IN` leaf in place, with no new DNF. A finite `LIMIT` keeps a window of twice the limit. Rows enter past a full window only when they beat its worst row, and a window drained to its limit reads a refill. The window's boundary is checked apart from the counters, since it moves with every admission. A step's changes leave the engine folded per row, each tagged with every audience it applies to, so a step costs the rows it touches and not the subscribers behind them.

The engine is single-threaded: its shared counters are `Rc<RefCell<_>>`, which the compiler keeps on one thread. If threads come, the sketch is one owning thread per table, since nothing is shared between tables.

## Windows

A query with `LIMIT L` keeps a window (`ivm::window`) of up to `2·L` held rows, best first, and a frontier: the worst order value known to be covered by storage, so every matching row better than it is held.

- A read that comes back full sets the frontier at its worst row; a short read means storage is exhausted and there is no frontier. An eviction pulls the frontier in to the evicted row, since that row is back in storage unheld.
- Admission: a row enters only if strictly better than the frontier. The boundary is pushed into the routing index, so a write beyond it never reaches the window; rows already held are exempt.
- Eviction: rows past capacity leave worst first.
- Refill: when the held rows drain to `L`, one read from the frontier, inclusive, fills back to capacity. When the order ends in the row key and the frontier is a read's worst row, the read starts strictly past it.
- Anchoring both admission and refill at the frontier rather than the worst held row keeps the top `L` exact.
- Several `ORDER BY` columns compare in turn: for `ORDER BY a, b` with frontier `(fa, fb)` the boundary is `a < fa OR (a = fa AND b < fb)`. A frontier holding `NULL` or `NaN` cannot be a predicate, so there is then no boundary, and refills are unthresholded.
- While a read is out the window publishes no boundary and asks for no refill, so nothing the read will miss is turned away.
- The client sees exactly the best `L`: each step's operations are narrowed to the change in that prefix.

A page under a gate is a window that drives an inner edge, so rows the edge rejects must not take a place.

- Held rows are candidates (undecided) or admitted (the gate let them through). The layer above sees both, so every candidate's sub rows are asked for; a client is sent the first `L` admitted rows.
- The page reaches in rounds. A round decides a batch of candidates once the reads that could open them have landed. While fewer than `L` are admitted, the next batch follows at twice the size, starting at `max(10·L, 100)`, never past the row limit.
- A page read whole takes its batches from rows it holds and keeps rejected rows apart, so a write that opens one's gate finds it in memory. A page read in batches reads each batch from its frontier and drops rejected rows.
- After `PAGE_ROUNDS` rounds without filling, the page is capped, holding fewer than `L` rows and reported by name, until an admitted row leaves.

## Joins

A query is a tree of single-table queries; each edge joins a child to its parent on equal keys. The edge's driver is the side whose rows pick the join values; the other side holds only rows matching one of them.

| Driver | Inner | Reads as | Shown |
|---|---|---|---|
| Main | no | `LEFT JOIN` | every parent row, with the child rows matching it |
| Sub | no | `RIGHT JOIN` | every child row, with the parent rows matching it |
| Main | yes | `INNER JOIN` from the parent | parent rows while a child row matches them |
| Sub | yes | `INNER JOIN` from the child | child rows under a shown parent, which they restrict |

The parser builds every inner edge driven from the parent; the planner (`sync::plan`) then picks each inner edge's driver from Postgres's estimates. A page that drives an inner edge is read in batches that double, dropping the rows the edge rejects.

The join layer (`ivm::multi`) registers each node as one single-table part and keeps the tree's state around them:

- Restriction: the driven part's filter carries `column IN set`, where the set is shared and owned by the tree. Writes on the driven table therefore route natively, and the layer only keeps counts. A value entering or leaving the set adds or removes one member, with nothing rebuilt.
- An `EXISTS` leaf in a node's own `WHERE` places the restriction where the author wrote it, for example inside an `OR`; an edge no leaf names is conjoined at the top. When a value leaves, its held rows are checked against the filter again rather than deleted, so a row another branch admits stays.
- Counts: for each edge and value, `left` counts driver rows, `shown` counts shown parent rows, and `matched` counts held child rows of an inner edge the main drives. Only zero crossings act: a value is fetched or pruned, children are admitted or retracted, and parent gates open or close. Arrivals and departures cascade down the tree by the same path.
- Gates: a row is shown only under a shown parent, except under a RIGHT edge and at the root. An inner edge the main drives cannot restrict the main, so the leaf becomes a gate: a main row is shown while some held child row carries its value. A row acts on the edge above only while its own gate is open (it has risen). Existence flows up through open gates and visibility flows down through shown rows, so there is no cycle.
- Exact and loose sets: the restriction is exact while the driver's set is complete. Under a page read in batches the edge is loose: the driven part keeps no `IN`, and a write carrying an unreferenced value makes the layer recall the driver's rows for it, so a gate that opens later is noticed. Under a page read whole the set keeps every value it ever saw.
- Driven windows: a driven node with its own `LIMIT` means the best `n` per parent row, so it is fanned into one part per referenced value, each with its own window.
- Sharing: subscriptions with an identical spec share one tree. Each operation is emitted once, carrying the tree's subscriber list by reference, so a write costs the same for one subscriber or ten thousand.
- Order: registration runs post-order as reads land. A node registers once the children driving it are live, so it gets its whole set at once. Within a step, driven parts are forwarded before their drivers, so a prune never resurrects a row. An in-place change arrives as a delete and add pair and is diffed per edge, so a kept join value never crosses zero.

## Watching a query

`on_change` keeps a query's rows current for its subscribers and sends each one only what changed.

- One Watch per statement and binds, shared by every subscriber of it. It holds the last view it sent: the query's rows in order, each under its key, at one position.
- A key is the primary key of each table in the `FROM`, in order, except a table joined on its whole primary key, whose row its parent already names. A count has one row and a constant key. Two rows under one key end the Watch with an error rather than send a change that cannot be told apart. Keys are a versioned byte encoding that never changes once shipped, so they can be stored and compared across replicas.
- After every step the engine thread checks each Watch: when its entry is ready and its generation moved, it joins the held rows as a read would and moves the view forward, then adds the changes to each subscriber's pending set at the cache's position. A settling or loading query is skipped, so no event shows rows that were never exact. Notices already queued are absorbed before Watches move, at most 256, so a burst of commits costs a Watch one new view.
- Moving a view forward relies on the engine replacing a changed table row, never editing it. A joined row made of the same row allocations as one in the last view is the same row: it keeps its order relative to the other kept rows, and its projected values and key are reused. Only the other rows are sorted, placed among the kept ones by binary search, projected, keyed and matched by key against the rows that went, to find what entered, changed and left. The last view holds its joined rows, so no allocation it compares against can be reused for another row.
- A subscriber's pending set holds at most one change per key: a slow subscriber gets one event with the net change since its last one, never a queue. An entry then a leave cancels; a leave then an entry of the same row cancels; a change keeps its oldest old row and newest new one, at the newest one's commit.
- Rows are encoded when the subscriber takes the event, on its own task, not on the engine thread.
- The first event is the whole view as entered rows, in the query's order. Each later event continues from the one before (`from` is the last `to`).
- A watched entry neither expires nor is evicted, and it is carried across an engine restart, still watched. After a restart no view goes out until the new engine's position passes the last one sent, so no event goes back; the next view is then diffed against the last one sent and marked as a re-sync.
- The engine can drop an entry without a lasting refusal, as when sizing a join fails right after a restart. A read registers it again on its next try; a Watch does the same, at most every 100 ms, for as long as a load may be stuck (`stuck_after`, 10 s), and ends with an error after that or on a lasting refusal. The Watches also move on the once-a-second sweep, so a quiet database does not leave one waiting.
- A step still costs one join and one hashed pass over the statement's rows, O(rows), plus O(changed rows × log rows) to place and key what changed; on an M-series laptop that is about 3.5 ms for a 50 000-row view and under 1 ms for 10 000 (`src/bin/watch_bench.rs`). Each Watch's last view counts within `max_memory`, beside the entries.
- A stream that fails, or a listener that ends, closes its subscription at once, so nothing collects changes for a consumer that will not take them.
- A listener is a task on Streamgres's runtime that takes one event at a time and runs the handler on it; a second task waits on it to catch a panic and record how it ended. Shutdown asks every listener to stop, waits up to `shutdown_wait` for each to finish its event, aborts the rest, then stops the engine, which ends every stream and drops pending changes.
- Lock order: the Watch registry, then the cache's state; a subscriber's inbox is taken last and alone.

## Modules

| Module | What it holds |
|---|---|
| `cache` | The public API, the held entries and their budgets, how a read waits, and the supervisor that runs the engine. |
| `cache::watch` | `on_change`: the Watches, row keys, the view diff and merging for slow subscribers. |
| `compose` | Joining, ordering and windowing a query's held rows into one answer. |
| `parser` | SQL and binds into the engine's query, and what a statement returns. |
| `model` | Values, rows, tables, queries and positions: what every other module speaks. |
| `ivm` | The engine: registration, the condition index, windows, joins and the deltas they produce. |
| `sync` | Running the engine against Postgres: storage reads, the runtime that lands them against the feed, the service, and join planning. |
| `sync::pg` | Postgres itself: the pool, snapshots, the change feed, estimates and the catalog. |
| `diesel` | `load_live` on Diesel queries, behind the `diesel` feature. |
