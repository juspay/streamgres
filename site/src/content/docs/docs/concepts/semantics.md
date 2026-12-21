---
title: Query semantics
description: What Streamgres queries support, and how changes reach subscribers.
---

## Supported

- **Filters:** `AND`, `OR`, `=`, `!=` (or `<>`), `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `IS NULL`, `IS NOT NULL`
- **Windows:** `ORDER BY` with `LIMIT`. A subscriber receives up to its page limit, then the changes to those rows as the window moves.
- **Joins:** `LEFT`, `RIGHT` and `INNER` at any depth; joins on several columns
- **`EXISTS`** anywhere in a filter, including inside `OR`
- **Per-parent limits:** the top *n* children of each parent row

A planner picks which side of each join drives it, from PostgreSQL's estimates, and refuses queries that would read too much. See [Query planning](/docs/concepts/planning/).

## How changes arrive

- An `UPDATE` reaches subscribers as one row upsert.
- A row leaving a result reaches them as one delete.
- Rows are identified by primary key.
- A large (TOASTed) value an update did not touch is filled in from the row the server already holds, or read again by key. `REPLICA IDENTITY FULL` is not needed.

## NULLs and joins

- Comparisons with `NULL` are false. `IS NULL` / `IS NOT NULL` are the null tests.
- `LEFT` keeps every parent row.
- `INNER` shows a parent only while a child matches, and a child only under a shown parent.
- `RIGHT` keeps every child row.

## Not supported yet

- `LIKE` / `ILIKE`, `NOT EXISTS`, and JSON operators. Such a query is refused with an error naming the reason; other queries on the connection are unaffected.
- Projections: every subscription holds full rows.
- Aggregates (`GROUP BY`, `COUNT`).
- The SQL parser accepts single-table queries only. Multi-table queries come from the client protocol or are built in code. See [the parser's rules](/docs/library/guide/#the-sql-parser).
- A join's child table needs an index on its join columns.

See [Status](/docs/project/status/) for the other current limitations.
