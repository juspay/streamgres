---
title: Supported SQL
description: "Which queries Streamgres can keep live, how joins and limits behave, and why a query is refused."
---

This page covers queries on the **sync server**. The Rust library accepts slightly different SQL; see [SQL in the library](/docs/reference/limits/#sql-in-the-library).

## At a glance

| | Supported | Not yet |
| --- | --- | --- |
| Conditions | - `=`, `!=`, `<`, `<=`, `>`, `>=`<br />- `IN`, `NOT IN`, `IS NULL`, `IS NOT NULL`<br />- `AND`, `OR`, nested | - `LIKE`, `ILIKE`<br />- JSON operators |
| Related tables | - `LEFT`, `RIGHT` and `INNER` joins, on one or more columns, nested<br />- `EXISTS`, also inside `OR` | - `NOT EXISTS` |
| Lists | - `ORDER BY` on one or more columns<br />- `LIMIT`, also per parent row | |
| Results | - Whole rows | - Chosen columns only<br />- `COUNT`, `GROUP BY` |

Every table needs a primary key.

## Limited lists

```sql
SELECT * FROM tickets WHERE status = 'open' ORDER BY created_at DESC LIMIT 20
```

This stays the newest 20 open tickets. A new ticket pushes the oldest one out. When one closes, the next takes its place, usually without another read from PostgreSQL.

## Joins and EXISTS

| Join | What the subscriber sees |
| --- | --- |
| `LEFT` | - Every parent row, with its children when there are any |
| `INNER` | - A parent only while it has a matching child |
| `RIGHT` | - Every child row |

- **Both sides are live.** A change to either table updates the result.
- **A child list can have its own limit,** such as the latest 3 comments of each ticket.
- **Index the child's join columns,** as you would for the same query in PostgreSQL. Without an index, first reads are slow and may time out.

## NULL

A comparison with `NULL` is never true, as in PostgreSQL. Use `IS NULL` and `IS NOT NULL`.

## How changes arrive

- An `UPDATE` arrives as the whole new row.
- A row that leaves the result arrives as a removal, whether it was deleted or just stopped matching.
- Large values that an update didn't touch arrive complete. You don't need `REPLICA IDENTITY FULL`.

## When a query is refused

Streamgres refuses a query it can't keep live, instead of running it slowly. Only that query fails, with an error that says why.

| Reason | What it means | What to do |
| --- | --- | --- |
| `unsupported` | - It uses something from the "Not yet" column | - Rewrite it |
| `plan_limit` | - It joins tables with nothing to narrow either side | - Add a condition or a `LIMIT` |
| `read_limit` | - One read would return more than 100,000 rows (`STREAMGRES_ROW_LIMIT`) | - Add a condition or a `LIMIT` |
| `read_timeout` | - One read took over 10 seconds (`STREAMGRES_READ_TIMEOUT_MS`) | - Add the index PostgreSQL needs for this query |

To see which queries your app has refused, read [Find the queries to rewrite](/docs/operate/observability/#find-the-queries-to-rewrite).
