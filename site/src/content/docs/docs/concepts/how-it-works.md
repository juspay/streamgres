---
title: How it works
description: The routing index, shared frames, join tree and runtime behind Streamgres.
---

A subscription starts with a database read at a consistent snapshot. After that, committed changes arrive from PostgreSQL's logical replication stream. Streamgres routes each change to matching subscriptions and sends only the resulting row additions, removals or updates.

```text
clients                       Streamgres                             PostgreSQL
  │                              │                                        │
  ├─ subscribe(SQL) ────────────>│                                        │
  │                              ├─ initial read at a consistent snapshot>│
  │<─ initial rows ──────────────┤                                        │
  │                              │<──── committed changes (logical ───────┤
  │                              │      replication, commit order)        │
  │                              ├─ which subscriptions does this touch?  │
  │<─ delta: rows added/removed ─┤                                        │
```

## Inside the engine

The engine has four parts.

### 1. Routing index

`src/ivm/index.rs`, `src/ivm/columns.rs`

- Each filter is normalized to an OR of ANDs.
- Every condition is filed in a per-column value index: equality maps, range maps, and set difference for `!=` / `NOT IN`.
- For a write, each column value is looked up once, which yields exactly the conditions it satisfies.
- Shared counters then fire the subscriptions whose conditions are all met.

The routing work depends on the indexed conditions matched by a write. Delivery work also depends on how many subscriptions the write actually affects.

### 2. Shared frames

`src/ivm/frames.rs`

- Each table keeps one copy of every row any subscription holds, tagged with its holders.
- Deletes, and rows that stop matching, are found directly from those tags.

### 3. Join tree

`src/ivm/multi.rs`

- A multi-table query is a tree of single-table subscriptions.
- A join is an `IN` condition over a shared set of join values, gaining or losing one member as rows come and go.
- Nothing is recomputed in proportion to the set's size.

### 4. Runtime and storage

`src/sync/`

- The engine never reads storage itself. It asks for the rows it needs and keeps routing.
- The runtime runs those reads at a PostgreSQL snapshot no newer than the engine's position.
- It brings each result up to date with the writes delivered meanwhile, so a subscriber never sees a row go backwards.

## The server

Around the engine, the server (`src/client/`) runs as a pipeline of threads:

| Thread | Job |
| --- | --- |
| Change feed | Decodes PostgreSQL's logical replication stream |
| Engine | Routes each change to the subscriptions it affects |
| Read pool | Queries PostgreSQL for initial rows |
| Group threads | Keep each client's view and build its messages |
| WebSocket server | Handles connections |

The engine never knows about clients. It emits one change per row with the list of subscriptions it concerns, so delivering a change costs the engine the same for one subscriber or ten thousand.
