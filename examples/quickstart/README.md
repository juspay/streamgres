# Streamgres quickstart

A query kept live in two minutes. Needs Docker and Rust 1.88+.

```bash
docker compose up -d --wait   # PostgreSQL with logical replication, a table and a publication
cargo run                     # reads the query every two seconds
```

In a second terminal, change the data and watch the first one update:

```bash
docker compose exec db psql -U postgres -d app \
  -c "UPDATE tickets SET status = 'closed' WHERE id = 1" \
  -c "INSERT INTO tickets VALUES (3, 7, 'open')"
```

Clean up with `docker compose down -v`. The walkthrough is the library
quickstart in the docs (`site/src/content/docs/docs/start/library.mdx`).
