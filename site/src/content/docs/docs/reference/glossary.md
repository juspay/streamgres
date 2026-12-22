---
title: Glossary
description: "The terms these docs use, each explained in a sentence."
---

## Ideas

| Term | Meaning |
| --- | --- |
| Live query | - A query whose result updates by itself when the data changes |
| Sync engine | - Software that keeps copies of data on many devices in step with the original |
| Local-first | - Apps that read and write data on the device, and sync in the background; see [Local-first apps](/docs/concepts/local-first/) |
| Eventually consistent | - Copies may be a moment behind the original, and always catch up; see [Sync and consistency](/docs/concepts/sync/) |
| Optimistic write | - A change shown on screen at once, before the server confirms it |
| Incremental view maintenance (IVM) | - Updating a stored result from each change, instead of computing it again |

## In Streamgres

| Term | Meaning |
| --- | --- |
| Subscription | - One client's interest in one live query |
| Client group | - The tabs of one browser that share synced data; it belongs to one user |
| Fresh sync | - A client discarding its rows and downloading them again |
| Refused query | - A query Streamgres can't keep live, failed with its reason; see [Supported SQL](/docs/reference/queries/#when-a-query-is-refused) |
| Engine | - The part that works out which live queries each write affects |
| Query endpoint, mutate endpoint | - The two addresses on [your application server](/docs/build/app-server/) that Streamgres calls for queries and writes |

## In PostgreSQL

| Term | Meaning |
| --- | --- |
| Write-ahead log (WAL) | - PostgreSQL's record of every change, in order |
| Logical replication | - PostgreSQL's way of streaming committed changes to other programs; also called the change stream or change feed here |
| Publication | - The list of tables whose changes are streamed |
| Replication slot | - PostgreSQL's bookmark for how far a reader of the stream has got |
| Snapshot | - A frozen view of the database at one moment |
