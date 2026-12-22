---
title: Your application server
description: "The two endpoints Streamgres calls on your application server, for identity, queries and writes."
---

The Streamgres server does not decide who a user is, what a named query means, or how a write is applied. It asks your application server, over two HTTP endpoints:

| Endpoint | Setting | What it does |
| --- | --- | --- |
| Query | `STREAMGRES_QUERY_URL` | Says who a connection belongs to, and turns query names and arguments into query ASTs |
| Mutate | `STREAMGRES_MUTATE_URL` | Applies a client's writes |

Both are the endpoints a [Zero](/docs/build/zero-clients/) application server already has. Every call carries the connection's auth token and, unless `STREAMGRES_FORWARD_COOKIES=false`, its cookies. A call may take up to `STREAMGRES_BACKEND_TIMEOUT_MS` (30 seconds by default); one that times out is reported as failed and not made again.

## Who a connection is

Before a connection is sent anything, the server posts an empty transform, `["transform", []]`, to the query endpoint with the connection's token and cookies.

- Your endpoint answers with a `QueryResponse` carrying `userID`: the user those credentials belong to, or `null` when it serves the request without one.
- The connection is refused with `Unauthorized` unless that `userID` is the one the client connected with.
- A client group belongs to the user of its first connection; no other user's connection can join it.
- The check is made once, when the connection opens.

With Zero's server helpers this is `handleQueryRequest({handler, schema, request, userID})`. The older `handleQueryRequest(handler, schema, request)` returns no `userID`, and every connection is then refused.

## Queries

A client asks for queries by name and arguments. The server posts them to the query endpoint as `["transform", [{id, name, args}]]` and receives a query AST for each. Your query code runs with the connection's credentials, so it can scope a query to the user, for example by adding a filter on their id.

The server caches each AST for `STREAMGRES_TRANSFORM_TTL_MS` (a minute by default), keyed by everything the request was made with: the token, cookies, origin, query name and arguments. So a screen reopened, a second tab or a reconnect does not pay the round trip again. A failed transform is never cached. With the one-minute default, a deploy that changes a query's shape reaches every client within a minute.

## Writes

A client's pushes are forwarded **unchanged** to the mutate endpoint, with the cookies and the `schema` and `appID` parameters.

In the **same transaction** as each write, your application server records:

- the client's last mutation id, in `<app>_<shard>.clients`;
- for a write it refuses with an application error, the result, in `<app>_<shard>.mutations`.

The publication must carry both tables. The server reads them from the change feed and sends them to the client **in the same message as the write's rows**, so a client never sees its write confirmed without its effects, or the reverse.

When a client acknowledges its mutation results, the server sends the mutate endpoint a cleanup push, so the results table does not grow without bound.
