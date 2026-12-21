---
title: Windows (ORDER BY / LIMIT)
description: How Streamgres keeps a top-N result exact as rows enter and leave, usually without reading the database again.
---

A query like this is a **window**: the top 20 rows by some order.

```sql
SELECT * FROM tickets WHERE status = 'open' ORDER BY created_at DESC LIMIT 20
```

A subscriber receives up to 20 rows, and then only the changes to them: a newer ticket pushes the oldest one out; a ticket in the window that gets closed leaves, and the next one moves in.

## The buffer

The hard case is a row *leaving* the window: something must take its place, and that row lives in the database. Re-reading on every departure would be slow, so Streamgres keeps a **doubled buffer**:

- The initial read asks for `2 × LIMIT` rows, not `LIMIT`.
- The subscriber sees the first `LIMIT`; the rest wait in the buffer.
- When a row leaves, the next buffered row moves in, with **no database round trip**.
- Only when departures drain the buffer down to `LIMIT` does the engine read again, to fill it back up.

## The frontier

The engine also tracks the **frontier**: the worst order value it knows is covered, meaning every matching row better than it is held.

The frontier does two jobs:

- **It filters writes during routing.** The condition "better than the frontier" is added to the routing index. A write far outside the window is filtered out before it reaches the subscription.
- **It anchors the refill.** The next read starts at the frontier, so it can never skip rows the engine has not read yet. That is what keeps the top-*N* exact.

When the read returns fewer rows than it asked for, the table has no more matching rows. There is then no frontier, and every matching row is held.

## Multiple columns

`ORDER BY` may name several columns, compared in turn. The frontier is then a tuple, and comparisons are lexicographic. For queries that come through the server, the primary key is appended to the ordering when it is missing, so pages are deterministic.

## Per-parent windows

In a [join](/docs/concepts/joins/), a child can have its own `LIMIT`: the top *n* comments of each ticket, for example. Each parent row gets its own window, maintained the same way.
