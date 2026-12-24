#!/usr/bin/env python3
"""Runs the benchmark: pods, dry run, rate ladder, limit search.

  ./bench.py setup       images, PostgreSQL and the app server
  ./bench.py selftest    planted faults that the checks must catch
  ./bench.py dry         what PostgreSQL can do without Streamgres
  ./bench.py ladder      each rate once
  ./bench.py fine        rates around the turning point, five times each
  ./bench.py busy        one busy channel, more and more viewers
  ./bench.py report      results/<name>/report.html
"""
import argparse
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
MACHINE = "sync-bench"
# Pinned, so every run uses the same PostgreSQL (17.12).
PG_IMAGE = "docker.io/library/postgres:17@sha256:1b1eb5b6a5814539681da4115da7c68dba070af277f94e0a771b05d3b2ff4b3a"
SG_IMAGE = "localhost/streamgres:bench"
BENCH_IMAGE = "localhost/syncbench:latest"
# Which VM cores and how much memory each pod gets.
LAYOUTS = {
    "agreed": {"streamgres": ("0-1", "4g"), "postgres": ("2-3", "2g"), "load": ("4-6", "2g"), "side": ("7", "512m")},
    # PostgreSQL gets the core the load pod does not need.
    "more-pg": {"streamgres": ("0-1", "4g"), "postgres": ("2-4", "2g"), "load": ("5-6", "2g"), "side": ("7", "512m")},
    # Streamgres gets a single core, so its own limit comes within reach.
    "one-core": {"streamgres": ("0", "4g"), "postgres": ("1-4", "2g"), "load": ("5-6", "2g"), "side": ("7", "512m")},
    # The same cores, with room for the load pod to record 150+ clients' deliveries.
    "one-core-big": {"streamgres": ("0", "3g"), "postgres": ("1-4", "1536m"), "load": ("5-6", "4g"), "side": ("7", "512m")},
    # Few writes, many viewers: the load pod receives every copy, so it gets the cores.
    "busy": {"streamgres": ("0-1", "3g"), "postgres": ("2", "1536m"), "load": ("3-6", "4g"), "side": ("7", "512m")},
    # Same, with a third core moved from the load pod to Streamgres.
    "busy3": {"streamgres": ("0-2", "3g"), "postgres": ("3", "1g"), "load": ("4-6", "4608m"), "side": ("7", "512m")},
}
PODS = dict(LAYOUTS["agreed"])
LADDER = [500, 1000, 2000, 4000, 8000]
REPEATS = 5
WRITERS = 32
# Streamgres settings that differ from its defaults, from --group-threads.
SG_ENV = {}


def sh(*cmd, check=True, timeout=None):
    done = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, timeout=timeout)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(map(str, cmd))}\n{done.stdout[-1500:]}\n{done.stderr[-1500:]}")
    return done.stdout.strip()


def podman(*cmd, **kw):
    return sh("podman", "--connection", f"{MACHINE}-root", *cmd, **kw)


def fence(pod, name=None):
    cores, memory = PODS[pod]
    # Same swap as memory means no swap.
    return ["--name", name or f"sb-{pod}", "--network", "host", "--cpuset-cpus", cores,
            "--memory", memory, "--memory-swap", memory, "--ulimit", "nofile=65536:65536"]


def bench(pod, *cmd, timeout=None):
    """One harness command in a pod of its own; its last output line is JSON."""
    name = f"sb-{pod}-{cmd[0]}"
    podman("rm", "-f", "-i", name)
    out = podman("run", "--rm", *fence(pod, name), BENCH_IMAGE, *cmd, timeout=timeout)
    return json.loads(out.splitlines()[-1]) if out else None


def wait_http(url, seconds=60):
    end = time.time() + seconds
    while time.time() < end:
        if sh("podman", "machine", "ssh", MACHINE, f"curl -fs -o /dev/null {url} && echo ok || true") == "ok":
            return
        time.sleep(0.3)
    raise RuntimeError(f"{url} did not answer\n" + podman("logs", "--tail", "20", "sb-streamgres", check=False))


def setup(async_commit=False):
    # The VM's own services stay on the last core, away from the pods.
    sh("podman", "machine", "ssh", MACHINE,
       "sudo systemctl set-property --runtime system.slice AllowedCPUs=7 && "
       "sudo systemctl set-property --runtime user.slice AllowedCPUs=7")
    # Everything that depends on PostgreSQL first, in its own call: podman removes the names
    # of one call in parallel, so PostgreSQL could otherwise go while a dependent still exists.
    podman("rm", "-f", "-i", "sb-load", "sb-null", "sb-sample", "sb-streamgres", "sb-side")
    podman("rm", "-f", "-i", "sb-postgres")
    podman("volume", "rm", "-f", "sb-pgdata")
    podman("run", "-d", *fence("postgres"), "--shm-size", "1g", "-v", "sb-pgdata:/var/lib/postgresql/data",
           "-e", "POSTGRES_HOST_AUTH_METHOD=trust", PG_IMAGE, "postgres",
           "-c", "wal_level=logical", "-c", "max_connections=200", "-c", "shared_buffers=512MB",
           "-c", "max_wal_size=4GB", "-c", "listen_addresses=127.0.0.1",
           # Commits that don't wait for the disk. Streamgres only sees a change once it is
           # flushed, so the WAL writer flushes every millisecond instead of every 200.
           *(["-c", "synchronous_commit=off", "-c", "wal_writer_delay=1ms"] if async_commit else []))
    podman("run", "-d", *fence("side"), BENCH_IMAGE, "app")
    wait_http("http://127.0.0.1:3001/health")
    for _ in range(100):
        # The first start of the image restarts PostgreSQL once; TCP is up only after that.
        if podman("exec", "sb-postgres", "pg_isready", "-h", "127.0.0.1", check=False).endswith("accepting connections"):
            break
        time.sleep(0.3)
    # Each run drops and re-makes it; it must exist before the first run's checks.
    podman("exec", "sb-postgres", "createdb", "-U", "postgres", "-h", "127.0.0.1", "bench")
    print("pods are up")


def start_streamgres():
    env = {"STREAMGRES_ADDR": "127.0.0.1:4848", "STREAMGRES_BASE_PATH": "/sync",
           "STREAMGRES_PG_DSN": "postgresql://postgres@127.0.0.1:5432/bench",
           "STREAMGRES_MASTER_PG_DSN": "postgresql://postgres@127.0.0.1:5432/bench",
           "STREAMGRES_QUERY_URL": "http://127.0.0.1:3001/query", "STREAMGRES_MUTATE_URL": "http://127.0.0.1:3001/push",
           "STREAMGRES_APP_ID": "bench", "STREAMGRES_SHARD": "0", "STREAMGRES_PUBLICATION": "bench_pub",
           "STREAMGRES_WARM_START_MS": "0", "STREAMGRES_ENABLE_ADMIN_ENDPOINTS": "true", "STREAMGRES_LOG": "warn", "STREAMGRES_METRICS_INTERVAL_MS": "1000", **SG_ENV}
    podman("rm", "-f", "-i", "-t", "20", "sb-streamgres")
    podman("run", "-d", *fence("streamgres"), *[x for k, v in env.items() for x in ("-e", f"{k}={v}")], SG_IMAGE)
    wait_http("http://127.0.0.1:4848/healthz")


def stop_streamgres():
    podman("stop", "-i", "-t", "30", "sb-streamgres")


def probe():
    """The fixed work on each of Streamgres's two cores."""
    out = []
    first, _, last = PODS["streamgres"][0].partition("-")
    for core in range(int(first), int(last or first) + 1):
        text = podman("run", "--rm", "--cpuset-cpus", core, BENCH_IMAGE, "probe")
        out.append(json.loads(text)["median_ms"])
    return out


class HostWatch:
    """How busy the Mac's slow and fast cores are, seen from outside the VM."""

    def __enter__(self):
        import psutil
        self.rows, self.stop = [], threading.Event()
        self.slow = int(sh("sysctl", "-n", "hw.perflevel1.physicalcpu"))

        def loop():
            psutil.cpu_percent(percpu=True)
            while not self.stop.wait(1):
                cores = psutil.cpu_percent(percpu=True)
                self.rows.append({"t": time.time(), "slow": sum(cores[:self.slow]) / 100,
                                  "fast": sum(cores[self.slow:]) / 100})
        self.thread = threading.Thread(target=loop)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()


def others():
    """Containers in the VM that are not ours: name -> id."""
    out = {}
    for line in podman("ps", "--format", "{{.Names}} {{.ID}}").splitlines():
        name, _, cid = line.partition(" ")
        if name and not name.startswith("sb-"):
            out[name] = podman("inspect", "-f", "{{.Id}}", name)
    return out


def vm_read(command):
    for attempt in range(5):
        try:
            return sh("podman", "machine", "ssh", MACHINE, command)
        except RuntimeError:
            time.sleep(2)
    raise RuntimeError(f"could not run in the VM: {command}")


def other_cpu():
    """CPU time (µs) of every container in the VM that is not one of our sb- pods, by full id."""
    ours = {podman("inspect", "-f", "{{.Id}}", n) for n in podman("ps", "-a", "--format", "{{.Names}}").split() if n.startswith("sb-")}
    out = {}
    for line in vm_read("grep -H usage_usec /sys/fs/cgroup/machine.slice/libpod-*.scope/cpu.stat || true").splitlines():
        path, _, value = line.partition(":usage_usec ")
        cid = path.split("libpod-")[-1].split(".scope")[0]
        if value and not cid.startswith("conmon-") and cid not in ours:
            out[cid] = int(value)
    return out


def wait_quiet():
    """Wait until other containers use under 0.005 core over 10 s and the VM has 1.5 GB free.
    (The judge allows 1 core-second in a run; 0.005 core for 120 s is 0.6.)"""
    while True:
        before = other_cpu()
        time.sleep(10)
        after = other_cpu()
        # Per container; a new one counts whole, a reset counter counts what it shows.
        used = sum((us - before[c] if c in before and us >= before[c] else us) for c, us in after.items()) / 10e6
        free_gb = int(vm_read("grep MemAvailable /proc/meminfo").split()[1]) / 1e6
        if used < 0.005 and free_gb > 1.5:
            return {"others": sorted(others()), "others_cores": round(used, 4), "vm_free_gb": round(free_gb, 2)}
        print(f"waiting: other containers use {used:.3f} cores, VM has {free_gb:.1f} GB free", flush=True)
        time.sleep(20)


def one_run(rate, secs=120, warmup=10, fault="none", viewers=2, writers=WRITERS, channels=100, batch=1, distinct=False,
            own_share=None, seed=1):
    """A fresh database and a fresh Streamgres, then one measured run."""
    stop_streamgres()
    no_replication_left()
    bench("side", "seed")
    start_streamgres()
    before = probe()
    ids = {p: podman("inspect", "-f", "{{.Id}}", f"sb-{p}") for p in ("streamgres", "postgres")}
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    podman("create", *fence("load"), BENCH_IMAGE, "run", "--rate", rate, "--secs", secs, "--warmup", warmup,
           "--writers", writers, "--fault", fault, "--viewers", viewers, "--channels", channels, "--batch", batch, "--distinct", "yes" if distinct else "no", "--drain", 180,
           *(["--own-share", own_share, "--seed", seed] if own_share is not None else []))
    ids["load"] = podman("inspect", "-f", "{{.Id}}", "sb-load")
    seen_others = others()
    others_before = sorted(c[:12] for c in other_cpu())
    ids["side"] = podman("inspect", "-f", "{{.Id}}", "sb-side")
    sampler(ids)
    with HostWatch() as host:
        text = podman("start", "-a", "sb-load", timeout=secs + warmup + 400)
    result = json.loads(text.splitlines()[-1])
    result["slot"] = "xyne_sync_slot_%"
    result["settings"] = fingerprint(kind="sg", rate=rate, secs=secs, warmup=warmup, writers=writers, batch=batch,
                                     channels=channels, viewers=viewers, distinct=distinct, own_share=own_share, seed=seed)
    podman("stop", "-t", "1", "sb-sample")
    result["samples"] = [json.loads(line) for line in podman("logs", "sb-sample").splitlines() if line.startswith("{")]
    me = podman("inspect", "-f", "{{.Id}}", "sb-sample")[:12]
    for sample in result["samples"]:
        (sample.get("others") or {}).pop(me, None)
    result["host"] = host.rows
    result["others"] = sorted(seen_others)
    result["others_before"] = others_before
    result["new_others"] = sorted(set(others()) - set(seen_others))
    times = [r["t"] for r in host.rows]
    result["mac_paused_s"] = max((b - a for a, b in zip(times, times[1:])), default=0)
    result["probe_ms"] = {"before": before, "after": probe()}
    state = json.loads(podman("inspect", "-f", "{{json .State}}", "sb-streamgres"))
    result["streamgres_died"] = not state["Running"]
    result["cores"] = {pod: cores for pod, (cores, _) in PODS.items()}
    result["streamgres_env"] = dict(SG_ENV)
    result["synchronous_commit"] = podman("exec", "sb-postgres", "psql", "-U", "postgres", "-tAc", "SHOW synchronous_commit")
    result["streamgres_log"] = podman("logs", "--tail", "20", "sb-streamgres", check=False)
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    return result


def psql(sql):
    return podman("exec", "sb-postgres", "psql", "-U", "postgres", "-h", "127.0.0.1", "-Atc", sql, "bench")


def no_replication_left():
    """Before seeding: no reader may still hold a slot or a replication connection."""
    podman("rm", "-f", "-i", "-t", "3", "sb-null")
    left = psql("SELECT string_agg(slot_name || ':' || active, ',') FROM pg_replication_slots WHERE active")
    senders = psql("SELECT count(*) FROM pg_stat_replication")
    if left or senders != "0":
        raise RuntimeError(f"replication still in use before the run: slots {left or '-'}, senders {senders}")


def fingerprint(**run):
    """Everything that must match for two runs to be compared."""
    image = lambda name: podman("image", "inspect", "-f", "{{.Id}}", name)
    files = ["bench.py", "judge.py", *sorted(str(p.relative_to(ROOT)) for p in (ROOT / "src").glob("*.rs"))]
    return {**run, "pods": {k: list(v) for k, v in PODS.items()}, "streamgres_env": dict(SG_ENV),
            "synchronous_commit": psql("SHOW synchronous_commit"), "wal_writer_delay": psql("SHOW wal_writer_delay"),
            # Every PostgreSQL setting that is not its default, as one hash.
            "pg_settings": psql("SELECT md5(string_agg(name || '=' || setting, ',' ORDER BY name)) "
                                "FROM pg_settings WHERE source NOT IN ('default', 'session', 'client')"),
            "images": {"streamgres": image(SG_IMAGE), "bench": image(BENCH_IMAGE), "postgres": image(PG_IMAGE)},
            "streamgres_commit": sh("git", "-C", ROOT.parent, "rev-parse", "HEAD"),
            "streamgres_dirty": bool(sh("git", "-C", ROOT.parent, "status", "--porcelain")),
            "harness": sh("git", "-C", ROOT, "hash-object", *files).split()}


def sampler(ids):
    """The 1-second sampler, in PostgreSQL's pid namespace so it can see the replication sender."""
    podman("run", "-d", *fence("side", "sb-sample"), "--pid", "container:sb-postgres",
           "-v", "/sys/fs/cgroup:/cg:ro", "--security-opt", "label=disable",
           BENCH_IMAGE, "sample", "--pods", ",".join(f"{k}={v}" for k, v in ids.items()))


def wait_sent(slot_like, deadline=60):
    """After the writes: wait until the slot's sender has sent all flushed WAL, or the deadline."""
    began = time.time()
    while time.time() - began < deadline:
        left = psql("SELECT coalesce(max(pg_current_wal_flush_lsn() - r.sent_lsn), -1) FROM pg_replication_slots s "
                    f"JOIN pg_stat_replication r ON r.pid = s.active_pid WHERE s.slot_name LIKE '{slot_like}'")
        if 0 <= float(left) < 1e6:
            return round(time.time() - began, 1)
        time.sleep(1)
    return None


def null_run(rate, secs=120, warmup=10, writers=WRITERS):
    """The same writes with no Streamgres: a reader on Streamgres's core takes the
    change stream with the options Streamgres asks for, and throws it away."""
    stop_streamgres()
    no_replication_left()
    bench("side", "seed")
    run = {"kind": "null", "rate": rate, "secs": secs, "warmup": warmup, "writers": writers, "batch": 1,
           "channels": 100, "viewers": 0, "distinct": False}
    try:
        # As Streamgres's own setup: the public schema, via the partition root; binary
        # pgoutput with logical messages, protocol 1, status every second.
        psql("CREATE PUBLICATION pnull FOR TABLES IN SCHEMA public WITH (publish_via_partition_root = true)")
        psql("SELECT pg_create_logical_replication_slot('nullreader', 'pgoutput')")
        podman("run", "-d", *fence("streamgres", "sb-null"), PG_IMAGE, "sh", "-c",
               "exec pg_recvlogical -h 127.0.0.1 -U postgres -d bench -S nullreader --start "
               "-o proto_version=1 -o publication_names=pnull -o binary=true -o messages=true "
               "-F 1 -s 1 -f - > /dev/null")
        time.sleep(2)
        ids = {p: podman("inspect", "-f", "{{.Id}}", n) for p, n in (("streamgres", "sb-null"), ("postgres", "sb-postgres"))}
        podman("rm", "-f", "-i", "sb-load", "sb-sample")
        podman("create", *fence("load"), BENCH_IMAGE, "dry", "--rate", rate, "--secs", secs, "--warmup", warmup,
               "--writers", writers)
        ids["load"] = podman("inspect", "-f", "{{.Id}}", "sb-load")
        seen_others = others()
        others_before = sorted(c[:12] for c in other_cpu())
        ids["side"] = podman("inspect", "-f", "{{.Id}}", "sb-side")
        sampler(ids)
        with HostWatch() as host:
            text = podman("start", "-a", "sb-load", timeout=secs + warmup + 120)
            # The sampler keeps going while the sender finishes, as it does in a Streamgres run.
            drained = wait_sent("nullreader")
            # A few more samples after the window, so the judge sees the end state.
            time.sleep(5)
        result = json.loads(text.splitlines()[-1])
        result["sender_drained_s"] = drained
        result["reader_running"] = json.loads(podman("inspect", "-f", "{{json .State}}", "sb-null"))["Running"]
        podman("stop", "-t", "1", "sb-sample")
        result["samples"] = [json.loads(line) for line in podman("logs", "sb-sample").splitlines() if line.startswith("{")]
        me = podman("inspect", "-f", "{{.Id}}", "sb-sample")[:12]
        for sample in result["samples"]:
            (sample.get("others") or {}).pop(me, None)
        result["host"] = host.rows
        result["others"] = sorted(seen_others)
        result["others_before"] = others_before
        result["new_others"] = sorted(set(others()) - set(seen_others))
        times = [r["t"] for r in host.rows]
        result["mac_paused_s"] = max((b - a for a, b in zip(times, times[1:])), default=0)
        result["cores"] = {pod: cores for pod, (cores, _) in PODS.items()}
        result["synchronous_commit"] = psql("SHOW synchronous_commit")
        result["reader"] = "pg_recvlogical: proto 1, binary, messages, status every 1 s"
        result["slot"] = "nullreader"
        result["settings"] = fingerprint(**run)
        return result
    finally:
        podman("rm", "-f", "-i", "sb-load", "sb-sample")
        podman("rm", "-f", "-i", "-t", "3", "sb-null")
        psql("SELECT pg_drop_replication_slot('nullreader') FROM pg_replication_slots WHERE slot_name = 'nullreader'")
        psql("DROP PUBLICATION IF EXISTS pnull")


def shape_run(*cmd):
    """Fresh items data and a fresh Streamgres, then one hydrate, storm or update command."""
    stop_streamgres()
    bench("side", "seed", "--data", "items")
    start_streamgres()
    # The sampler watches every pod, as in the other tests.
    ids = {p: podman("inspect", "-f", "{{.Id}}", f"sb-{p}") for p in ("streamgres", "postgres", "side")}
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    podman("create", *fence("load"), BENCH_IMAGE, *cmd)
    ids["load"] = podman("inspect", "-f", "{{.Id}}", "sb-load")
    seen_others = others()
    others_before = sorted(c[:12] for c in other_cpu())
    ids["side"] = podman("inspect", "-f", "{{.Id}}", "sb-side")
    podman("run", "-d", *fence("side", "sb-sample"), "-v", "/sys/fs/cgroup:/cg:ro", "--security-opt", "label=disable",
           BENCH_IMAGE, "sample", "--pods", ",".join(f"{k}={v}" for k, v in ids.items()))
    def overflows():
        # `podman machine ssh` now and then fails for a moment, so try again.
        for attempt in range(5):
            try:
                return int(sh("podman", "machine", "ssh", MACHINE, "nstat -az TcpExtListenOverflows").split()[-2])
            except RuntimeError:
                time.sleep(2)
        raise RuntimeError("could not read the kernel's listen overflow counter")
    before = overflows()
    result = json.loads(podman("start", "-a", "sb-load", timeout=1800).splitlines()[-1])
    # Connections the kernel turned away because Streamgres's accept queue was full.
    result["listen_overflows"] = overflows() - before
    podman("stop", "-t", "1", "sb-sample")
    result["pods"] = [json.loads(line) for line in podman("logs", "sb-sample").splitlines() if line.startswith("{")]
    podman("rm", "-f", "-i", "sb-load", "sb-sample")
    result["cores"] = {pod: cores for pod, (cores, _) in PODS.items()}
    result["streamgres_env"] = dict(SG_ENV)
    return result


def show_shape(r):
    if r["test"] == "update":
        line = f"update {r['shape']:>6} x{r['clients']:<4} p50 {r['latency_ms']['p50']:>7.2f}  p99 {r['latency_ms']['p99']:>7.2f} ms  missing {r['missing']}"
    elif r["test"] == "storm":
        line = f"storm {r['spread']:>4} x{r['clients']:<5} p50 {r['wait']['p50']:>8.1f}  p99 {r['wait']['p99']:>8.1f}  all {r['all_ready_ms']:>8.1f} ms  failed {len(r['failed'])}"
    else:
        line = f"hydrate {r['case']:>11} ({r['rows']} rows) cold p50 {r['cold']['p50']:>7.2f}  warm p50 {r['warm']['p50']:>7.2f} ms"
    wrong = r.get("wrong_clients", 0) or sum(not s["right"] for s in r.get("samples", []))
    print(line, f" wrong {wrong}", "; ".join(r["problems"][:2]), flush=True)
    return wrong == 0 and not r.get("failed") and not r.get("missing")


def shape_selftest():
    """Each planted fault must change the result in the way we expect."""
    clean = shape_run("update", "--shape", "filter", "--writes", 100)
    slow = shape_run("update", "--shape", "filter", "--writes", 100, "--fault", "delay:20")
    dropped = shape_run("update", "--shape", "filter", "--writes", 100, "--fault", "drop")
    fast = shape_run("hydrate", "--case", "filter-50", "--warm", 20, "--fault", "delay:20")
    late = shape_run("hydrate", "--case", "filter-50", "--warm", 20, "--fault", "delay:40")
    for r in (clean, slow, dropped, fast, late):
        show_shape(r)
    print("pokes until ready:", sorted({s["pokes"] for s in fast["samples"] + late["samples"]}))
    p50 = lambda r: r["latency_ms"]["p50"]
    pokes = lambda r: __import__("statistics").median(s["pokes"] for s in r["samples"] if s["kind"] == "warm")
    checks = {
        "a clean update run has no problems": clean["problems"] == [] and clean["missing"] == 0,
        "a planted 20 ms delay adds 20 ms to an update": 19 <= p50(slow) - p50(clean) <= 24,
        "a dropped change is caught": dropped["wrong_clients"] == 1 and dropped["missing"] > 0,
        # The delay is per poke, and a hydrate may take more than one.
        # Two delays, so any fixed overhead cancels: 20 ms more per poke must show as 20 ms more.
        "20 ms more delay per poke adds 20 ms per poke to a hydrate": 19 * pokes(late) <= late["warm"]["p50"] - fast["warm"]["p50"] <= 22 * pokes(late),
    }
    print("hydrate delay per poke: %.1f ms" % ((late["warm"]["p50"] - fast["warm"]["p50"]) / pokes(late)))
    for name, passed in checks.items():
        print("PASS" if passed else "FAIL", name)
    return all(checks.values())


def save(folder, name, data):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{name}.json").write_text(json.dumps(data))


def show(result):
    from judge import judge
    verdict = judge(result)
    p99 = [w["latency_ms"]["p99"] for w in result["windows"]]
    print(f"target {result['target_rate']:>6.0f}  committed {result['committed_rate']:>7.1f}/s  "
          f"p50 {result['windows'][-1]['latency_ms']['p50']:>8.2f}  p99 by duration {p99} ms  "
          f"{verdict['verdict'].upper()}  {'; '.join(verdict['notes'])}", flush=True)
    return verdict


def selftest():
    """Each planted fault must change the result in the way we expect."""
    clean = one_run(500, secs=12, warmup=3)
    show(clean)
    dropped = one_run(500, secs=12, warmup=3, fault="drop")
    slow = one_run(500, secs=12, warmup=3, fault="delay:20")
    p50 = lambda r: r["windows"][-1]["latency_ms"]["p50"]
    checks = {
        "a clean run has no problems": clean["problems"] == [] and clean["never_delivered"] == 0,
        "a dropped change is caught": dropped["wrong_clients"] == 1 and dropped["never_delivered"] > 0,
        "a planted 20 ms delay is measured as 20 ms": 19 <= p50(slow) - p50(clean) <= 24,
    }
    for name, passed in checks.items():
        print("PASS" if passed else "FAIL", name)
    print("p50 clean / delayed:", p50(clean), p50(slow), "| planted drop:", dropped["problems"][:2])
    return all(checks.values())


def dry(folder, alone=(1, 2, 4, 8, 16, 32, 64), streaming=(8, 16, 32, 64)):
    """PostgreSQL alone, then PostgreSQL also streaming its changes to a reader
    that throws them away. The second is the ceiling for any sync engine here."""
    stop_streamgres()
    plain, streamed = [], []
    for writers in alone:
        bench("side", "seed")
        plain.append(bench("load", "dry", "--writers", writers, "--secs", 8))
        print("alone    ", plain[-1], flush=True)
    psql = lambda sql: podman("exec", "sb-postgres", "psql", "-U", "postgres", "-h", "127.0.0.1", "-Atc", sql, "bench")
    for writers in streaming:
        bench("side", "seed")
        psql("CREATE PUBLICATION p FOR ALL TABLES; ")
        psql("SELECT pg_create_logical_replication_slot('nullreader', 'pgoutput')")
        podman("rm", "-f", "-i", "sb-null")
        podman("run", "-d", *fence("load", "sb-null"), PG_IMAGE, "sh", "-c",
               "exec pg_recvlogical -h 127.0.0.1 -U postgres -d bench -S nullreader --start "
               "-o proto_version=1 -o publication_names=p -F 1 -s 1 -f - > /dev/null")
        row = bench("load", "dry", "--writers", writers, "--secs", 8)
        behind = float(psql("SELECT pg_current_wal_lsn() - sent_lsn FROM pg_stat_replication"))
        written = float(psql("SELECT pg_current_wal_lsn() - restart_lsn FROM pg_replication_slots"))
        row.update(unsent_bytes=behind, wal_bytes=written)
        streamed.append(row)
        print("streaming", row, flush=True)
        podman("rm", "-f", "-i", "-t", "3", "sb-null")
    save(folder, "dry", {"alone": plain, "streaming": streamed})


def versions():
    return {"streamgres_commit": sh("git", "-C", ROOT.parent, "rev-parse", "HEAD"),
            "postgres": podman("run", "--rm", PG_IMAGE, "postgres", "--version"),
            "machine": sh("sysctl", "-n", "machdep.cpu.brand_string"),
            "macos": sh("sw_vers", "-productVersion"), "podman": sh("podman", "--version"),
            "pods": PODS}


def main():
    options = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    options.add_argument("command", choices=["setup", "selftest", "dry", "ladder", "fine", "busy", "report", "one",
                                                  "shape-selftest", "hydrate", "storm", "update", "grid", "pgonly"])
    options.add_argument("--name", default="local")
    options.add_argument("--layout", choices=LAYOUTS, default="agreed")
    options.add_argument("--writers", type=int, default=WRITERS)
    options.add_argument("--batch", type=int, default=1, help="edits per transaction")
    options.add_argument("--max-deliveries", type=int, default=600_000,
                         help="grid: skip cells whose deliveries/s the load pod cannot record")
    options.add_argument("--distinct", action="store_true", help="each client its own query, not one shared per channel")
    options.add_argument("--own-share", type=float, help="share of clients, picked at random, with their own query")
    options.add_argument("--async-commit", action="store_true", help="setup: PostgreSQL commits without waiting for the disk")
    options.add_argument("--rates", type=lambda t: [int(x) for x in t.split(",")])
    options.add_argument("--repeats", type=int, default=REPEATS)
    options.add_argument("--secs", type=int, default=120)
    options.add_argument("--viewers", type=lambda t: [int(x) for x in t.split(",")])
    options.add_argument("--rate", type=int, default=100, help="writes per second for busy")
    options.add_argument("--cases", default="filter-50,filter-500,filter-5000,page,top", help="hydrate cases")
    options.add_argument("--clients", type=lambda t: [int(x) for x in t.split(",")], help="storm or update clients")
    options.add_argument("--shapes", default="filter,page,top", help="update shapes")
    options.add_argument("--group-threads", type=int, help="Streamgres threads that build pokes (its default: 1)")
    args = options.parse_args()
    if args.name == "local" and args.command in ("hydrate", "storm", "update"):
        args.name = "update" if args.command == "update" else "hydrate"
    folder = ROOT / "results" / args.name
    PODS.update(LAYOUTS[args.layout])
    if args.group_threads:
        SG_ENV["STREAMGRES_GROUP_THREADS"] = str(args.group_threads)
    if args.command == "setup":
        setup(args.async_commit)
    elif args.command == "selftest":
        sys.exit(0 if selftest() else 1)
    elif args.command == "dry":
        dry(folder, *([(), (32, 64, 96)] if args.layout != "agreed" else []))
    elif args.command == "one":
        for rate in args.rates:
            one = {"viewers": args.viewers[0], "channels": 1} if args.viewers else {}
            result = one_run(rate, secs=args.secs, writers=args.writers, batch=args.batch, distinct=args.distinct, **one)
            save(ROOT / ".work", f"one-{rate}", result)
            show(result)
    elif args.command == "ladder":
        save(folder, "versions", versions())
        for rate in args.rates or LADDER:
            result = one_run(rate, writers=args.writers)
            save(folder / "raw", f"ladder-{rate}", result)
            show(result)
    elif args.command == "fine":
        # Go through all rates, then repeat, so a slow spell on the Mac
        # does not hit only one rate.
        for repeat in range(1, args.repeats + 1):
            for rate in args.rates:
                path = folder / "raw" / f"fine-{rate}-{repeat}.json"
                if not path.exists():
                    result = one_run(rate, writers=args.writers)
                    save(folder / "raw", path.stem, result)
                    print(f"#{repeat} ", end="")
                    show(result)
    elif args.command == "busy":
        # All viewers on one channel. As with fine: all counts, then repeat.
        save(folder, "versions", versions())
        for repeat in range(1, args.repeats + 1):
            for viewers in args.viewers:
                path = folder / "raw" / f"busy-{viewers}-{repeat}.json"
                if not path.exists():
                    # The seed fixes which clients get their own query, and differs between repeats.
                    result = one_run(args.rate, secs=args.secs, writers=args.writers, viewers=viewers, channels=1,
                                     distinct=args.distinct, own_share=args.own_share, seed=repeat * 1000 + viewers)
                    save(folder / "raw", path.stem, result)
                    print(f"#{repeat} {viewers:>5} viewers ", end="")
                    show(result)
    elif args.command == "grid":
        # Writes/s x clients on one channel. In each row the client count grows,
        # and stops after a valid run fails or falls behind: larger counts would too.
        from judge import judge
        if args.name == "local":
            folder = ROOT / "results" / ("grid-distinct" if args.distinct else "grid-shared")
        settings = {"secs": args.secs, "writers": args.writers, "batch": args.batch, "distinct": args.distinct,
                    "layout": args.layout, "channels": 1}
        save(folder, "versions", versions())
        plan = []
        for rate in args.rates:
            stopped = None
            for viewers in args.viewers:
                cell = {"rate": rate, "viewers": viewers}
                if stopped:
                    plan.append(cell | {"status": f"not run: {stopped} clients already fell behind"})
                    continue
                if rate * viewers > args.max_deliveries:
                    plan.append(cell | {"status": "not measured: load generator limit"})
                    continue
                status = "run"
                for repeat in range(1, args.repeats + 1):
                    path = folder / "raw" / f"grid-{rate}-{viewers}-{repeat}.json"
                    if path.exists():
                        old = json.loads(path.read_text()).get("grid_settings")
                        if old != settings:
                            sys.exit(f"{path} was measured with {old}, not {settings}: use another --name")
                    for attempt in range(3):
                        if path.exists():
                            break
                        quiet = wait_quiet()
                        result = one_run(rate, secs=args.secs, writers=args.writers, viewers=viewers,
                                         channels=1, batch=args.batch, distinct=args.distinct)
                        result["before_run"] = quiet
                        result["grid_settings"] = settings
                        print(f"#{repeat} {rate:>6}/s {viewers:>4} clients ", end="")
                        verdict = show(result)
                        if any("other container" in n for n in verdict["notes"]):
                            # Someone else's work spoiled it: keep it, and measure the cell again.
                            save(folder / "raw" / "disturbed", f"{path.stem}-{int(time.time())}", result)
                            continue
                        save(folder / "raw", path.stem, result)
                    if not path.exists():
                        status = "not measured: disturbed by other containers 3 times"
                        break
                    v = judge(json.loads(path.read_text()))
                    if v["verdict"] in ("failed", "falling behind") and v["valid"]:
                        stopped = viewers
                plan.append(cell | {"status": status})
        save(folder, "plan", plan)
    elif args.command == "pgonly":
        # Paired: at each rate, PostgreSQL with a reader that throws changes away, then Streamgres.
        from judge import sender
        save(folder, "versions", versions())
        # Pairs must share every setting but the reader: refuse to resume over a change.
        same = lambda f: {k: v for k, v in f.items() if k not in ("kind", "rate", "viewers")}
        want = same(fingerprint(kind="", rate=0, secs=args.secs, warmup=10, writers=args.writers, batch=1,
                                channels=100, viewers=0, distinct=False))
        for old in sorted((folder / "raw").glob("*.json")):
            got = json.loads(old.read_text()).get("settings")
            if got is None or same(got) != want:
                sys.exit(f"{old} was measured with other settings or harness: use another --name")
        for repeat in range(1, args.repeats + 1):
            for rate in args.rates:
                for kind in ("null", "sg"):
                    path = folder / "raw" / f"{kind}-{rate}-{repeat}.json"
                    if path.exists():
                        continue
                    quiet = wait_quiet()
                    if kind == "null":
                        result = null_run(rate, secs=args.secs, writers=args.writers)
                    else:
                        result = one_run(rate, secs=args.secs, writers=args.writers)
                    result["before_run"] = quiet
                    save(folder / "raw", path.stem, result)
                    if same(result["settings"]) != want:
                        sys.exit(f"{path} ran with settings that differ from the series")
                    print(f"#{repeat} {kind:4} {rate:>6}/s", sender(result), flush=True)
    elif args.command == "shape-selftest":
        sys.exit(0 if shape_selftest() else 1)
    elif args.command in ("hydrate", "storm", "update"):
        save(folder, "versions", versions())
        if args.command == "hydrate":
            plan = [(f"one-{c}", ("hydrate", "--case", c)) for c in args.cases.split(",")]
        elif args.command == "storm":
            plan = [(f"storm-{spread}-{n}", ("storm", "--clients", n, "--spread", spread))
                    for n in args.clients for spread in ("same", "ten")]
        else:
            plan = [(f"update-{shape}-{n}", ("update", "--shape", shape, "--clients", n))
                    for shape in args.shapes.split(",") for n in args.clients]
        # As with fine: everything once, then repeat.
        for repeat in range(1, args.repeats + 1):
            for name, cmd in plan:
                path = folder / "raw" / f"{name}-{repeat}.json"
                if not path.exists():
                    result = shape_run(*cmd)
                    save(folder / "raw", path.stem, result)
                    print(f"#{repeat} ", end="")
                    show_shape(result)
    else:
        from report import build_all
        print(build_all(ROOT / "results"))


if __name__ == "__main__":
    main()
