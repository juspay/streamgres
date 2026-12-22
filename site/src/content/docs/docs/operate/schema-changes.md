---
title: Schema changes
description: Which schema changes Streamgres follows while it runs, and which stop the server.
---

Streamgres learns about schema changes from DDL event triggers it installs on the primary at startup. The triggers record the published schema before and after each DDL statement in that transaction's WAL, so the change feed sees the change in commit order, alongside the data.

## Followed while running

Two kinds of change are picked up without a restart:

- **A table created** with a primary key.
- **A column added** with no default, or a constant default such as `DEFAULT 'x'`, `DEFAULT 0`, `DEFAULT true` or `DEFAULT '{}'::jsonb`.

The rows already in memory get the new column, and the new shape is served from the next read snapshot on. Clients are sent nothing for the change.

## Changes that stop the server

**Any other change to a served table stops the server**, with one log line naming the change. That includes:

- dropping or renaming a column or a table;
- changing a column's type or the primary key;
- adding a column with an expression default, such as `DEFAULT now()`.

Once restarted, by your orchestrator or by hand, the server loads the schema as it then is, and every client starts over. **Plan these migrations as a restart.**

## Publication changes

A change to the publication that would leave served tables stale also stops the server:

- turning off one of its change types, or `publish_via_partition_root`;
- adding a row filter to a served table;
- leaving one of a served table's columns out.

A column is left out by narrowing a table's column list, by adding a table with a list that leaves one out, or by adding a column to a table whose list does not name it. **With a column list, `ALTER TABLE … ADD COLUMN` also needs the column added to the list.**

The log line says how to restore the publication. Until then, startup refuses it for the same reason. Changes to other publications are ignored.

## Clients built for a newer schema

A client whose schema names a table or column the database does not have yet is refused with `SchemaVersionNotSupported`. **Migrate the database before shipping a frontend that needs the change.**

## After upgrading Streamgres

Existing DDL functions are validated at startup, not replaced. If a new version changes them, startup stops. Run this on the primary before starting the new version:

```bash
server print-ddl-triggers
```

It prints the trigger SQL for the configured app, shard and publication, to install by hand.
