---
title: Glossary
description: "The terms the Streamgres docs use, each in a sentence, with a link to where it is explained."
---

| Term | Meaning |
| --- | --- |
| Buffer | - The extra rows a [window](/docs/concepts/windows/) reads beyond its `LIMIT`, so a row that leaves is replaced without a read |
| Change stream, change feed | - PostgreSQL's logical replication stream of committed changes, which Streamgres reads |
| Client group | - The tabs of one client that share state; it belongs to the user of its first connection |
| Donor | - A held query that differs only by a larger `LIMIT`, used to serve a new subscription without a read |
| Driver, driven | - In a [join](/docs/concepts/joins/), the side whose rows decide the join values, and the side restricted by them |
| Fresh sync | - A client discarding its rows and downloading them again, after state it needed was lost |
| Frontier | - The worst order value a window knows is covered; writes beyond it are filtered out |
| Hydrate | - Loading a query's first rows and registering it to stay live |
| Node, tree | - A multi-table query is a tree; each table in it is a node, maintained as its own single-table query |
| Page | - A node with `ORDER BY` / `LIMIT`; read in batches, never whole |
| Plan | - Which side of each join drives it, decided from PostgreSQL's estimates; see [Query planning](/docs/concepts/planning/) |
| Position | - A location in PostgreSQL's write-ahead log (an LSN); the engine is at exactly one at any moment |
| Publication | - The PostgreSQL object naming the tables the change stream carries |
| Refusal | - A query Streamgres will not keep live, failed with its reason; see [Limits](/docs/concepts/limits/) |
| Replication slot | - PostgreSQL's record of how far a change-stream reader has read |
| Routing | - Finding the subscriptions a write affects by looking up its values in indexes of conditions; see [Routing](/docs/concepts/routing/) |
| Shared frame | - The one copy of each row any subscription holds, tagged with its holders |
| Snapshot | - A consistent view of PostgreSQL at one position; first reads run at one no newer than the engine |
| Subscription | - One client's interest in one query, kept live |
| Transform | - Your query endpoint turning a named query and its arguments into a query |
| Twin | - An identical query already held; a new subscriber is served from its rows without a read |
| View | - A query's maintained result, shared by every subscription to that query |
| Window | - A query with `ORDER BY` / `LIMIT`; its top rows are kept exact as rows enter and leave |
