# Contributing to Streamgres

- **Bugs:** open an issue with the query, the write that produced the wrong answer, what you expected and what you saw. A failing test is the best report.
- **Larger changes:** open an issue to discuss the design first; always for the types in `src/model/`, which are index keys throughout the engine.
- **Security issues:** report them privately through GitHub's private vulnerability reporting, not in a public issue.

Before writing code, read [docs/design.md](docs/design.md) for how the library works and [docs/style.md](docs/style.md) for how its code is written. [docs/decisions.md](docs/decisions.md) records why it behaves as it does.

## Build and test

You need Rust 1.88 or newer, and PostgreSQL with `wal_level = logical` for the live tests.

```bash
cargo fmt --all --check
cargo clippy --lib -- -D warnings                                  # dead code shows here
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --all-features
```

The live tests run when `STREAMGRES_PG_DSN` is set and report themselves skipped otherwise:

```bash
docker run -d --name pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17 \
  -c wal_level=logical -c max_replication_slots=32 -c max_wal_senders=32

STREAMGRES_PG_DSN=postgresql://postgres:postgres@localhost:5432/postgres \
  cargo test --release --all-features
```

CI runs all of the above against PostgreSQL 17 on every pull request, with `--locked`, so commit `Cargo.lock` with any dependency change. It also runs the engine benchmark on your branch and the base branch; a change to the write path should come with the numbers from `cargo run --release --features internals --bin bench`, and a regression needs an explanation.

## Where tests go

- `src/<module>_tests.rs`: tests that need a module's private items.
- `tests/unit/`: tests of one module through its public items, at the module's path.
- `tests/scenarios/`: engine behaviour on in-memory storage.
- `tests/live/`: anything touching PostgreSQL, snapshots or the change feed.
- `tests/conformance/`: production application queries; a change that makes one fail or be refused says why in its pull request.

## Pull requests

- One change per pull request; refactors and behaviour changes go separately.
- Describe what changed, why, and how it was tested, for a reviewer who has not seen the issue.
- Commit messages: a short imperative summary, then the why when it is not obvious.

## License

Streamgres is licensed under the [Apache License, Version 2.0](LICENSE). Unless you say otherwise, a contribution you submit is licensed under the same terms, as section 5 of the license provides. Code ported from other Apache-2.0 projects keeps its original attribution.
