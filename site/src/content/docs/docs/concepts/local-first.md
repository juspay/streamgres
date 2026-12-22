---
title: Local-first apps
description: "What local-first means, which parts of it you get with Streamgres and a Zero client today, and which you don't."
---

In a **local-first** app, the screen reads and writes data on the device, and a **sync engine** keeps that data in step with the server in the background. People don't wait for the network to see a click work.

Streamgres is the server side of that: it decides which rows each device needs and keeps them current. The client keeps the local copy. Today that client is [Zero](/docs/build/zero-clients/); Streamgres's own is [in design](/docs/project/changelog/#being-built).

## What you get today

| | With Streamgres and a Zero client |
| --- | --- |
| Instant reads | - Yes, for rows already on the device |
| Instant writes | - Yes: the client shows the change at once (an *optimistic* write), then your server confirms or rejects it |
| Live updates from other people | - Yes |
| Only the data a user needs | - Yes: a device syncs the results of its queries, not whole tables |
| Reading offline | - Yes, for rows already on the device |
| Writing offline | - No: Zero [rejects writes](https://zero.rocicorp.dev/docs/connection) while disconnected |
| Long periods offline | - No: a client away too long [downloads its data again](/docs/concepts/sync/#when-something-fails) |
| Data that outlives the server | - No: PostgreSQL is the source of truth, not the device |

So it suits apps that should **feel** local and stay live while people work together. If your app must keep working for days without a network, it isn't the right fit today.

## Where writes go

1. The client applies the change to its local copy, and the screen updates.
2. Your application server checks the change and writes it to PostgreSQL.
3. Streamgres sees the commit and sends it to every client it affects, including the one that made it.
4. The client replaces its guess with the real result.

If your server rejects the write, the client undoes its local change. PostgreSQL decides the order of writes, so devices don't have to merge conflicting copies.
