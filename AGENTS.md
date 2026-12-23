# AGENTS.md

How a coding agent works in this repository. [CONTRIBUTING.md](CONTRIBUTING.md)
holds the code style, where tests go and what CI runs; follow it too.

## Before you start

- Start from the latest `main`, on a branch and in a clone or worktree of your
  own, so nobody's uncommitted work is touched.
- Look for an open issue or pull request on the same problem first.
- Check that no benchmark is running on the machine, in its processes and its
  containers. Builds and tests distort the numbers. Wait if one is.

## Making the change

1. **Reproduce it.** Before fixing a bug, write a test that fails for the reason
   you think it does. Reading the code is not enough.
2. **Fix the cause.** Trace every caller of what you change. Keep the diff
   small, and leave other problems you find to their own pull requests.
3. **Ask about edge cases** whose right behaviour is not clear from the code or
   from what PostgreSQL does.

## Testing

- For a change in behaviour, the new test fails without the change and passes
  with it. Show both.
- Compare results with what PostgreSQL returns for the same query. Anything
  that touches snapshots, the change feed or windows is also tested against a
  real PostgreSQL, with `STREAMGRES_PG_DSN` set. Without it the live tests
  report themselves skipped, which is not a pass.
- Make an interleaving deterministic: hold a read and land it later, rather
  than rely on timing.
- For the engine, add a seeded randomized check against a brute-force answer
  when the state space is larger than a few cases.
- Run the full suite and the lints as CI does. For a change to the
  write path, run `cargo run --release --bin bench` before and after it.

## Review

Every change is reviewed twice before it is pushed:

1. By whoever asked for it, against the diff and the test output.
2. By a fresh agent that did not write it and is not told what the first
   review found. It tries to break the change, not to confirm it.

Check each finding against the code before acting on it. After a fix, run the
affected tests again.

## Commits and pull requests

- One change per pull request, with a short imperative commit summary.
- No AI attribution in commits or descriptions, such as `Co-Authored-By` or
  "Generated with" lines.
- Keep the description short: the problem as a user sees it, the cause, the
  fix, and how it was tested. State what was not tested.
