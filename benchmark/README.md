# Benchmark: Streamgres on 1 CPU core

How many writes per second, and how many clients, one CPU core of Streamgres can serve. Three charts come out of it:

1. **Latency as writes per second grow**: p50, p90 and p99 of the time Streamgres takes with each update.
2. **Core use as writes per second grow**: how much of its one core Streamgres uses, from the same runs.
3. **Latency as clients grow**: 2,000 writes per second, 2 to 300 clients, each picked at random to share one query or have its own.

Our results were measured on Streamgres commit `140f5a7`; the numbers behind them are in [`measured/points.json`](measured/points.json). To draw our three charts: `python3 charts/make_charts.py measured/points.json <folder>`. `just charts` draws them from your own runs.

| | Result on 1 core |
|---|---|
| Writes per second | Steady in every run up to **22,500**; about **25,000** is the edge (8 of 11 runs kept up). From 30,000 updates queue up in bursts. |
| Core use | 73% at 25,000 writes/s, levelling off near 90% past the limit. |
| Clients (2,000 writes/s, mixed queries) | Kept up to **300 clients** (600,000 deliveries/s), the most we tested; p99 16 ms inside Streamgres. The core is full from about 250. |
| Clients (2,000 writes/s, all sharing one query) | Kept up to **150 clients**. At 175 Streamgres **ran out of memory** (3 GB) and died in 2 of 3 runs. |

## What the results mean

**Past the limit, the slowest updates suffer first.** Most changes still arrive in a few milliseconds, but p99 climbs steeply. From commit to client, median of the valid runs:

| Writes/s | Runs that kept up | p50 | p99 | p99 inside Streamgres | Core use |
|---|---|---|---|---|---|
| 22,500 | 3 of 3 | 2.1 ms | 13 ms | 4 ms | 68% |
| 25,000 | 8 of 11 | 2.2 ms | 14 ms | 5 ms | 73% |
| 27,500 | 5 of 6 | 2.2 ms | 14 ms | 5 ms | 80% |
| 30,000 | 1 of 6 | 3.1 ms | 146 ms | 11 ms | 88% |
| 35,000 | 0 of 5 | 4.6 ms | 691 ms | 20 ms | 91% |
| 40,000 | 0 of 3 | 6.2 ms | 405 ms | 20 ms | 92% |

- **Why**: every write costs CPU, and work arrives in bursts. As the core fills up there is less spare time to absorb a burst, so changes wait, then drain. In the valid runs every change was still delivered. What sets off each spike is not known.
- **The limit is Streamgres's own**: with a reader that throws the changes away in its place, on the same core, PostgreSQL's replication sender kept up at 25,000, 30,000 and 35,000 writes/s, and at 40,000 in one of two runs (the other spiked and recovered). It used at most 0.44 of a core on average. `bench.py pgonly` runs this comparison.
- **Sharing one query has its own limit**: in the mixed runs only about half the clients share a query, so 300 mixed clients does not mean 300 clients can share one.
- **Not tested**: runs longer than 2 minutes, and server hardware.

The write-rate points combine every series run at this setup, including the PostgreSQL comparison, so they hold more runs than `just writes` makes.

## The setup

Everything runs in a Podman VM with 8 cores. Each part is pinned to its own cores, so nothing competes with Streamgres:

| Part | Cores | Memory (`one-core` / `one-core-big`) |
|---|---|---|
| Streamgres, built from this checkout | 0 | 4 GB / 3 GB |
| PostgreSQL 17, `synchronous_commit=off` | 1–4 | 2 GB / 1.5 GB |
| Writers and WebSocket clients (`load`) | 5–6 | 2 GB / 4 GB |
| Query endpoint and sampler (`side`) | 7 | 512 MB |

Benchmark 3 uses `one-core-big`: past 150 clients the test clients need more than 2 GB. Streamgres's core is the same in both.

- **Writers** update one row per transaction at a fixed rate, each write on its own schedule.
- **Clients** connect over the WebSocket sync protocol, subscribe and check every change they receive.
- **Benchmarks 1 and 2**: 64 writers, 100 channels with 2 clients each, so every write goes to 2 clients.
- **Benchmark 3**: 8 writers at 2,000 writes/s on one channel that every client watches. A seeded coin flip gives each client either the shared query or its own (`--own-share 0.5`).
- Every run: a fresh database and a fresh Streamgres, 10 seconds of warm-up, then 2 minutes measured.

### What is measured

- **At the client**: from PostgreSQL acknowledging the commit to the client receiving the change. One sample per change per client.
- **Inside Streamgres** (the charts): Streamgres's own `end_to_end` timer, from the feed decoding a transaction to the update carrying it being written to the client's socket. One sample per update per client, timed from the oldest write in the update; its buckets are exact to within about 20%.
- **Core use**: the share of Streamgres's core that was busy, kernel work on that core included.

Past the limit the inside timer understates the delay: the backlog waits in PostgreSQL's change stream, before the timer starts. That is why each run's verdict is judged at the client.

### Verdicts

`judge.py` gives each run one verdict, by rules set before the runs:

- **Keeping up**: p99 over the whole run stays within 1.25× of p99 over the first 30 seconds (or within 10 ms of it), and every change was delivered.
- **Falling behind**: the delay grows through the run.
- **Unstable**: p99 rose through the run, but the delay did not keep growing: spikes that drained.
- **Failed**: Streamgres died, a client got wrong data, or changes were lost.
- **Not valid**: something other than Streamgres broke the run (writers late, the VM paused). These are kept and counted, not used.

The limit is the highest rate where runs keep up. A rate counts only if PostgreSQL and the load pod had room to spare; otherwise the result is a lower bound. The Mac's own load is recorded in each run but not checked, so keep it quiet.

## Run it

The tools (Podman, just, Rust, and Python with `psutil` and `matplotlib`) come from `flake.nix`: run `nix develop` in this folder for a shell with all of them. The recipes use `caffeinate`, so as written they run on macOS.

```bash
cd benchmark
nix develop      # a shell with every tool below
just vm          # once: create and start the VM
just images      # build Streamgres from this checkout, and the benchmark image
just test        # unit tests
just selftest    # a clean run must pass; a dropped change and a 20 ms delay must be caught
just writes      # benchmarks 1 and 2, about 1 hour
just clients     # benchmark 3, about 1.5 hours
just report      # results/report.html: every run with its verdict
just charts      # results/charts/: the three charts from your runs
```

Runs are saved in `results/<name>/raw/`. Repeated runs that already exist are skipped, so an interrupted series resumes where it stopped; the first pass of `just writes` (each rate once) always runs again. Nothing checks that old and new runs used the same build: move `results/` away before measuring another one.

To check our numbers exactly, build the commit they were measured on: `git checkout 140f5a7 -- ../src ../Cargo.toml ../Cargo.lock` before `just images`.

### Rules for a fair run

- One benchmark at a time: everything shares one machine. Check `pgrep -fl 'bench\.py'` and `podman --connection sync-bench-root ps` first.
- Keep the machine plugged in and quiet: no builds or other heavy work while a series runs.
- Keep bad runs. Don't re-run until one passes; run more repeats and report them all.
- If you change the harness, run `just selftest` before trusting new numbers.

The charts draw the limit line at 25,000 writes/s, our measured value. If your runs differ, change `LIMIT` in `charts/make_charts.py`. `just charts` needs both series run.

## Files

| File | What it does |
|---|---|
| `bench.py` | Sets up the pods, runs each benchmark, saves each run |
| `judge.py` | Gives each run its verdict |
| `src/` | The `syncbench` image: writers, WebSocket clients, sampler and query endpoint (Rust) |
| `report.py`, `report.html` | `results/report.html`, every run with its verdict |
| `charts/` | The three charts |
| `flake.nix` | The tools, for `nix develop` |
| `measured/points.json` | Our results: p50, p90, p99 and core use at each point |
