---
title: Connect Zero clients
description: Use an unmodified @rocicorp/zero client with the Streamgres sync server.
---

The Streamgres server speaks the sync protocol of [Zero](https://zero.rocicorp.dev) by Rocicorp, so an unmodified Zero client connects to it in place of zero-cache. Zero keeps the local copy of the data on the device; see [Local-first apps](/docs/concepts/local-first/) for what that gives you.

| | |
| --- | --- |
| Client | `@rocicorp/zero` 1.9 |
| Protocol | Zero sync protocol v51 |
| Queries | Named queries, turned into query ASTs by your application server's query endpoint |
| Writes | Custom mutators, run by your application server's mutate endpoint |

## Connect

Point the client's `server` option at the Streamgres server, including its base path:

```ts
import { Zero } from '@rocicorp/zero';

const zero = new Zero({
  server: 'http://<host>:4848/zero',
  // the rest of your Zero options are unchanged
});
```

The path is `STREAMGRES_BASE_PATH`: `/zero` by default, and `/sync` in the repository's `.env.example`. The client connects under it at `<base path>/sync/v51/connect`.

Then point the server at your application server's endpoints, with `STREAMGRES_QUERY_URL` and `STREAMGRES_MUTATE_URL`. They are the same query and mutate endpoints zero-cache uses; [Your application server](/docs/build/app-server/) says what each must do.

## What a connection goes through

1. **Admission.** Before anything is sent, the server asks the query endpoint who the connection's credentials belong to. The connection is refused with `Unauthorized` unless the answer matches the `userID` the client connected with. A client group belongs to the user of its first connection.
2. **Schema check.** A client whose schema names a table or column the database does not have is refused with `SchemaVersionNotSupported`.
3. **Queries.** Each named query is turned into an AST by the query endpoint, planned, and registered. The client receives its rows, then only the changes to them.
4. **Writes.** Pushes go to the mutate endpoint unchanged. The confirmation arrives in the same message as the write's rows.

## Reconnecting

A client group's state outlives its last connection by `STREAMGRES_GROUP_TTL_MS` (a minute by default; an hour is recommended in production).

- **A client back within that time is caught up** with what changed while it was away, instead of downloading everything again.
- **A client that fell behind on a live connection** is sent the messages it missed from the group's log, up to `STREAMGRES_GROUP_LOG_BYTES` per group.
- **After a server restart**, state is gone: every client starts a fresh sync, which drops its unsent writes.

## What differs from zero-cache

- **Queries** must be [supported](/docs/reference/queries/). A query using an unsupported feature is refused with an error naming the reason; the rest of the app is unaffected.
- **No history across restarts**, as above.
- **One replica**, with state in memory. See [Deploy](/docs/operate/deploy/).
- Inspector messages are ignored.
