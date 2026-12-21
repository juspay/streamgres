---
title: Consistency
description: Why a Streamgres subscriber never sees a row go backwards.
---

A live query has two sources of rows:

- **Initial reads:** the rows already in the database when someone subscribes.
- **The stream:** changes committed after that.

If the two disagree, a subscriber can see a row go backwards, for example an old value arriving after a newer one. Streamgres rules that out by putting everything at **one position** in PostgreSQL's write-ahead log.

## One position

The engine sits at exactly one position at every moment: the log location of the last write it routed. Changes arrive from logical replication in **commit order**.

## Reads are never ahead

When a subscription needs rows from the database, the read runs at a PostgreSQL snapshot that is **at or behind** the engine's position, never ahead of it.

Reads take time, and the stream keeps moving. So when a read returns:

1. Every write delivered since the read's snapshot that touches a row of its result is applied to the result first.
   - A deleted row, or a new version that no longer matches, is dropped.
   - A new version that still matches replaces the old one.
2. What remains is exactly what the engine's position implies, and the engine adopts it.

Nothing waits for anything. A read behind the stream is caught up, and a read ahead of it cannot exist.

## What this guarantees

- **No row goes backwards.** Every subscriber's result moves forward with the log.
- **Changes in commit order.** Writes are routed in the order PostgreSQL committed them.
- **Initial rows and live changes agree.** A read lands already caught up with the writes that arrived while it ran.

## Large values

PostgreSQL leaves a large (TOASTed) value out of the change when an update did not touch it. Streamgres fills it in from the row it already holds, or reads the row again by key. `REPLICA IDENTITY FULL` is not needed.

## Across restarts

The engine's state is in memory. After a server restart, a client that missed changes starts a fresh sync. See [Status](/docs/project/status/).
