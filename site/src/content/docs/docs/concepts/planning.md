---
title: Query planning and limits
description: How Streamgres decides which side of each join drives it, and why some queries are refused.
---

A [join](/docs/concepts/joins/) can be kept live from either side. Which side drives it decides how many rows the server holds in memory, so the server plans every multi-table query before it registers.

## What a node holds

Each table in a query tree is a **node**. A node holds one of three things:

| The node is… | It holds |
| --- | --- |
| **Read whole** | Every row its filter matches |
| **Driven** | Only the rows matching the join values its driver references |
| **A page** (`LIMIT`) | Its window |

## Counting

For every node it may have to decide, the planner asks PostgreSQL for two estimates, both capped at the row limit plus one:

- **Alone:** the node's own filter, with its `EXISTS` conditions taken as true. This is what it holds when it drives.
- **Narrowed:** the join result at that node, with its `EXISTS` conditions answered by the tables below it. This is what it holds when those tables drive it.

Estimates come from PostgreSQL's planner: `EXPLAIN` and `pg_stats`. **Nothing is executed.** Each estimate is remembered for `STREAMGRES_ESTIMATE_TTL_MS` (a day by default), and dropped early when a table's statistics change after an `ANALYZE` or `VACUUM`, or on a schema change.

## The rule

The tree is sized from the leaves up and decided from the root down by one rule:

**A node's children drive it when they cut it down by more than they cost.**

- Every node gets the smaller of two costs: read whole, or driven by its children (its narrowed count plus what each driving child holds).
- Only a child with a bounded size can drive.
- A node already driven from above drives every inner join below it without comparing: its rows are the few its driver's values reach.
- Under a page, every bounded child drives, so the window is restricted exactly.
- On a tie, `STREAMGRES_JOIN_PREFERRED_SIDE` decides (`parent` by default), except that a page never wins a tie.

### An example

A reader may see a canvas if they created it, or if they are a participant directly, through a group, or through a channel. With twenty thousand canvases and a page of twenty, the plan runs from the leaves:

1. The reader's few memberships drive their groups and channels.
2. Those, and the reader's own participations, drive a few hundred participations.
3. Those drive the page: `canvases WHERE createdBy = me OR id IN (…) ORDER BY … LIMIT 20`, one read.

Counted alone instead, the page against a whole participants table would have walked that table.

## Pages

A page is never read whole, whatever its count. When a page drives, it is read in **batches**: the first ten times its `LIMIT`, doubling each round, with the rows its joins reject dropped. So no page holds more than its rounds read.

A page is estimated without its cursor, so turning a page asks PostgreSQL nothing the first page did not.

## Refusals

A query with no bounded plan is **refused**, with an error naming its tables, unless it has a page (the page then drives, as above). Separately, any single read returning more than `STREAMGRES_ROW_LIMIT` rows (100,000 by default) is refused.

A refused query fails on its own; other queries on the connection are unaffected. Each refusal appears in the `query refused` log event and the `queries_refused_total` metric, named, so you can find the query to rewrite. See [Observability](/docs/operate/observability/).

## Plans are remembered

A tree's outcome, a plan or a refusal, is remembered for `STREAMGRES_PLAN_TTL_MS` (ten minutes by default), keyed by the query's shape and literals. So the same query from another subscriber is not planned again. With `STREAMGRES_PLAN_FILE` set, the shapes seen are saved, and planned again at the next startup before the server reports ready.
