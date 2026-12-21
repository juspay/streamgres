---
title: Joins and EXISTS
description: How a multi-table query stays live as rows on either side come and go.
---

A multi-table query, such as tickets with their assignee and their latest comments, is a **tree**:

```text
tickets  WHERE status = 'open'
├── users     (assignee)      LEFT join
└── comments  ORDER BY created_at DESC LIMIT 3 per ticket
```

Each node is a single-table query, maintained by the same engine as any other. Each edge is a join.

## Driver and driven

Every join has a side that **drives** it:

- The driver's rows decide which join values are referenced: the ticket ids, or the assignee ids.
- The driven side carries the restriction `column IN <those values>` inside its own filter.

Because the restriction is part of the driven side's filter, writes on the driven table route like any other write:

- A matching row with a referenced value is added.
- A held row whose value stops being referenced is deleted.
- A row with an unreferenced value never fires at all.

When a ticket enters the result, its id joins the set, and the comments for it start to route. When it leaves, its id leaves the set. The set changes one member at a time, so **nothing is recomputed in proportion to its size**.

## Join types

| Join | What the subscriber sees |
| --- | --- |
| `LEFT` | Every parent row, with its children when they exist |
| `INNER` | A parent only while a child matches, and a child only under a shown parent |
| `RIGHT` | Every child row |

`EXISTS` can appear anywhere in a filter, including inside `OR`. Joins can be on several columns, and nest to any depth.

## Planning

For each join, a planner picks which side drives it, using row counts. It refuses queries that would read too much, with an error naming the reason.

The child table needs an index on its join columns, as it would for the same query in PostgreSQL.

## Shared trees

Subscriptions that register the same multi-table query share one tree, so twenty clients watching the same screen cost the engine one tree.
