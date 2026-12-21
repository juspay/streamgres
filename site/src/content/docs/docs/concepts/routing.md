---
title: Routing and shared views
description: How a write finds exactly the subscriptions it affects, and how identical queries share one view.
---

Most systems that keep queries live do one of two things on every write: re-run the queries, or check the write against every subscription. Both get slower as subscriptions grow. Streamgres does neither: it looks the write up in an index of conditions.

## A write is looked up, not checked

Every subscription's filter is normalized to an **OR of ANDs**, and each condition is filed in a per-column index:

| Condition | Index |
| --- | --- |
| `team = 3`, `status IN ('open', 'blocked')` | Equality maps: value → conditions |
| `price >= 100`, `created_at < '2026-01-01'` | Range maps, ordered by value |
| `status != 'closed'`, `team NOT IN (1, 2)` | Set difference: everything except the listed values |

When a row changes, each of its column values is looked up once. That yields exactly the conditions it satisfies. Shared counters then fire the subscriptions whose conditions in one AND-group are all met.

**The result:** going from 100 to 10 000 subscriptions, a write still touches the same 3–4 conditions. Routing a write takes 0.9 µs at 100 subscriptions and 3.7 µs at 10 000 (see [Benchmarks](/docs/project/benchmarks/)).

## What a subscription receives

For each write, a subscription receives one of four things:

| Before the write | After the write | The subscription receives |
| --- | --- | --- |
| Row in the result | Row in the result | An update of the row |
| Row not in the result | Row in the result | An add |
| Row in the result | Row not in the result | A delete |
| Row not in the result | Row not in the result | **Nothing**: the write never reaches it |

The last row is the point: a write that does not touch a result costs that subscription nothing.

## Shared frames

Each table keeps **one copy** of every row that any subscription holds, tagged with the subscriptions that hold it. So:

- a row held by 500 subscriptions is stored once;
- when a row is deleted, or stops matching, its holders are found from its tags directly, without searching.

## Shared views

Subscriptions to **the same query** share one view:

- **Twins:** an identical query is found through a query-keyed index. The new subscriber is served from the shared rows in memory, without a database read.
- **Donors:** a query that differs only by a smaller `LIMIT` can be served from a larger one's held rows, also without a database read.

The engine emits each change once, with the list of subscriptions it concerns. Delivering it to one subscriber or ten thousand costs the engine the same.
