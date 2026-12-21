---
title: Zero clients
description: Connect unmodified @rocicorp/zero clients to the Streamgres server.
---

The Streamgres server speaks the sync protocol of [Zero](https://zero.rocicorp.dev) by Rocicorp, so an unmodified Zero client connects to it.

| | |
| --- | --- |
| Client | `@rocicorp/zero` 1.9 |
| Protocol | Zero sync protocol v51 |
| Queries | Named queries, turned into query ASTs by your application server's query endpoint |
| Writes | Custom mutators, run by your application server's mutate endpoint |

## Connect

Point the client's `server` option at the Streamgres server:

```ts
const zero = new Zero({
  server: 'http://<host>:4848/sync',
  // the rest of your Zero options are unchanged
});
```

The path is `STREAMGRES_BASE_PATH`, `/sync` by default. Set `STREAMGRES_QUERY_URL` and `STREAMGRES_MUTATE_URL` to your application server's endpoints; see [Deploy](/docs/operate/deploy/).

## What differs from zero-cache

- **No history across restarts.** A client that reconnects after missing changes starts a fresh sync, which drops its unsent mutations.
- **Query support** follows [Query semantics](/docs/concepts/semantics/); a query using an unsupported feature is refused with an error naming the reason.
- Inspector messages are ignored.
