# How the code is written

Adapted from TigerBeetle's [TIGER_STYLE](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md). The goals, in order: safety, performance, then the experience of whoever reads the code next.

## Scope

- New modules follow every rule here from their first line.
- Existing code is brought in line where it is changed: a touched function is split under 70 lines and gains its assertions. A sweep first would stall real work, and new code must not add debt.

## Rules

- **Every line earns its place.** Code no public call can reach is removed, not kept for later; the default build reports it as dead. Code used only by tests sits behind the `internals` feature.
- **Limits on everything.** Each bound is a named constant or a `Config` setting: rows per read, bytes per query, queries kept, plans kept.
- **Short functions.** At most 70 lines (clippy enforces it); branching stays in the parent and loops move into helpers. Leaf functions are pure where they can be.
- **Assertions.** `assert!` for invariants checked in constant time, kept in release builds; `debug_assert!` for checks that walk a whole collection. Check a contract where a value is made and where it is used. A failed assertion panics the engine thread, which the supervisor restarts; it never takes down the host process.
- **Errors.** Every error is handled. Malformed input, from an application or from Postgres, is an error returned, never a panic.
- **Names.** Nouns, with units last (`lag_age_ms`); one term never means two things.
- **Sizes.** Explicitly sized types in anything stored; a compile-time assertion pins the size of hot types such as `Value`.
- **Dependencies.** No new dependency without a reason written next to it in `Cargo.toml`.
- **No `unsafe`.** The crate forbids it.

## Comments

- One plain sentence each, giving the why or the intuition, never what the next line does.
- No multi-line blocks; detail that needs more than a sentence goes into [design.md](design.md) or [decisions.md](decisions.md).
- Rustdoc examples on the public API are the only multi-line text.

## Tests

- Every behaviour change comes with a test that fails without it.
- Each test file names the promise it guards; two tests of one promise are merged.
- Anything touching Postgres is tested against a real one (`tests/live`).
