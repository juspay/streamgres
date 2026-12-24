"""Decides what a run means. The rules were fixed before the first real run."""


def rate_of(samples, get):
    """Average growth per second of a counter between the first and last sample."""
    points = [(s["t"], get(s)) for s in samples]
    points = [(t, v) for t, v in points if v is not None]
    if len(points) < 2 or points[-1][0] == points[0][0]:
        return None
    return (points[-1][1] - points[0][1]) / (points[-1][0] - points[0][0])


def measured(result):
    start = result["started_at"]
    return [s for s in result["samples"] if start <= s["t"] <= start + result["secs"]]


def cores(result, pod):
    used = rate_of(measured(result), lambda s: (s.get(pod) or {}).get("cpu_us"))
    return None if used is None else used / 1e6


def threads(result):
    """Cores used by each Streamgres thread."""
    samples = [s for s in measured(result) if s.get("sg")]
    names = samples[-1]["sg"]["threads"] if samples else {}
    out = {n: rate_of(samples, lambda s: s["sg"]["threads"].get(n)) for n in names}
    return {n: v for n, v in out.items() if v}


def others_cpu(result):
    """CPU used by containers that are not ours during the measured part:
    total core-seconds, and the most cores in any one second."""
    samples = [s for s in measured(result) if "others" in s]
    before = set(result.get("others_before", []))
    total = peak = 0.0
    for a, b in zip(samples, samples[1:]):
        second = 0.0
        for cid, us in (b["others"] or {}).items():
            prev = (a["others"] or {}).get(cid)
            if prev is None:
                # First seen now. If it existed before the run, its counter so far
                # is old time: start counting from here. Otherwise it is all new.
                prev = us if cid in before else 0
            # A counter that went down was reset: what it shows now is new time.
            second += (us - prev if us >= prev else us) / 1e6
        total += second
        peak = max(peak, second / max(b["t"] - a["t"], 1e-9))
    return {"total_s": total, "peak": peak} if samples else None


def coverage(result, get):
    """Share of measured samples where get() has a value."""
    samples = measured(result)
    return sum(get(s) is not None for s in samples) / max(len(samples), 1)


def validity(result, present):
    """Why a run says nothing about the system under test: the checks shared by
    judge() and sender(). `present` says whether a sample has the reader's data."""
    invalid = []
    if result["committed_rate"] < 0.98 * result["target_rate"]:
        invalid.append(f"only {result['committed_rate']:.0f}/s were committed")
    samples = [s for s in measured(result) if present(s)]
    if len(samples) < 0.9 * result["secs"]:
        invalid.append(f"only {len(samples)} resource samples for {result['secs']} s")
    if result["write_failures"]:
        invalid.append("some writes failed")
    for pod, share in {"load": 0.85, "postgres": 0.90}.items():
        first_core, _, last_core = result["cores"][pod].partition("-")
        limit = share * (int(last_core or first_core) - int(first_core) + 1)
        used = cores(result, pod)
        if used is not None and used > limit:
            invalid.append(f"{pod} was out of CPU ({used:.2f} cores)")
    # Our pods' CPU must have been measured, or we cannot say they had room.
    for pod in ("load", "postgres"):
        if coverage(result, lambda s: (s.get(pod) or {}).get("cpu_us")) < 0.9:
            invalid.append(f"CPU data for {pod} is missing in over 10% of seconds")
    if "others_before" in result and coverage(result, lambda s: s.get("others")) < 0.9:
        invalid.append("other containers were not watched in over 10% of seconds")
    # Someone else's containers in the VM must not have taken CPU during the run.
    other = others_cpu(result)
    if other and (other["total_s"] > 1 or other["peak"] > 0.3):
        invalid.append(f"another container used CPU: {other['total_s']:.1f} core-seconds, up to {other['peak']:.2f} cores")
    if result.get("new_others"):
        invalid.append(f"another container started during the run: {', '.join(result['new_others'])}")
    if any("database holds" in p for p in result.get("problems", [])):
        invalid.append("the database and our record of writes differ")
    # The Mac's own 1-second watcher stops while the Mac sleeps.
    times = [r["t"] for r in result.get("host", [])]
    paused = result.get("mac_paused_s", max((b - a for a, b in zip(times, times[1:])), default=0))
    if paused > 5:
        invalid.append(f"the Mac paused for {paused:.0f} s (sleep?)")
    # The load pod's 10 ms timer firing far too late means the VM froze for a
    # moment: the clients could not receive either, so latency then is not Streamgres's.
    if result["wake_late_ms"].get("max", 0) > 200:
        invalid.append(f"the load pod froze for {result['wake_late_ms']['max']:.0f} ms")
    if result["wake_late_ms"]["p99"] > 5:
        invalid.append(f"the load pod woke up {result['wake_late_ms']['p99']:.0f} ms late")
    return invalid


def judge(result):
    """verdict: keeping up / falling behind / unstable / failed / not valid."""
    first, _, whole = [w["latency_ms"] for w in result["windows"]]
    notes, invalid = [], validity(result, lambda s: s.get("sg"))
    # Same p99 for a quarter and for all of the run, give or take noise.
    steady = whole["p99"] <= max(1.25 * first["p99"], first["p99"] + 10)
    # A typical change at the end waits longer than almost any at the start.
    growing = result["last_tenth_ms"]["p50"] > max(first["p99"], 10)

    lost = result["never_delivered"] and result["drain_end"] == "stalled"
    # Changes still undelivered 3 minutes after the writes stopped: it fell behind,
    # however steady p99 looked.
    late = result["never_delivered"] and result["drain_end"] == "timeout"
    if result["drain_end"] == "timeout":
        notes.append("clients had still not caught up when we stopped waiting")
    if result["streamgres_died"] or result["wrong_clients"] or lost:
        # Wrong data is Streamgres's failure, whatever else happened.
        verdict = "failed"
        notes.append("Streamgres stopped" if result["streamgres_died"] else
                     f"{result['wrong_clients']} clients wrong, {result['never_delivered']} changes missing")
    elif invalid:
        verdict = "not valid"
    elif steady and not late:
        verdict = "keeping up"
    elif growing or late:
        verdict = "falling behind"
    else:
        verdict = "unstable"
    slow = sum(c < 0.8 * result["target_rate"] for c in result["per_second"]["committed"])
    if slow and not invalid:
        notes.append(f"writes slowed down in {slow} of {result['secs']} seconds, then caught up")
    probes = result["probe_ms"]["before"] + result["probe_ms"]["after"]
    if max(probes) > 1.15 * min(probes):
        notes.append(f"speed probe varied {min(probes):.0f}-{max(probes):.0f} ms")
    return {"verdict": verdict, "notes": invalid + notes, "valid": not invalid}


def sender(result):
    """Did PostgreSQL's replication sender keep up with the writes? Works the
    same for a Streamgres run and a null-reader run.

    Backlog: WAL flushed but not yet sent by the run's own slot (flush - sent),
    in seconds of the run's WAL rate, so it does not depend on row size. WAL
    not yet flushed is reported apart: the sender cannot send it in either run.
    Verdicts, over the measured window:
    - sender kept up: backlog never above 0.25 s
    - sender spiked, recovered: above 0.25 s at times, but the mean over the
      last 10 s of the window at most 0.05 s
    - sender fell behind: that mean above 0.05 s, or the sender had not sent
      everything in the 60 s after the window
    Also reported, to say who held the sender back: the sender's own CPU, the
    whole of the reader's core (kernel work included), the reader's own CPU,
    and sent minus what the reader confirmed (not used in the verdict).
    Not valid: as judge(); the slot, the sender's CPU, the reader's core or the
    reader's CPU missing in over 10% of seconds; the slot missing in the last
    10 s; no sample after the window; a second slot streaming; a sender restart; a dead reader; or the
    writers below 80% of the target in over 5% of seconds."""
    window = measured(result)
    end = result["started_at"] + result["secs"]
    like = result.get("slot", "")
    match = (lambda n: n.startswith(like[:-1])) if like.endswith("%") else (lambda n: n == like)

    def ours(x):
        slots = (x.get("pg") or {}).get("slots") or []
        mine = [r for r in slots if match(r["slot"]) and r.get("active") and r.get("sent") is not None]
        return mine[0] if len(mine) == 1 else None

    invalid = validity(result, lambda s: (s.get("pg") or {}).get("slots") is not None)
    rows = [(x, ours(x)) for x in window if ours(x)]
    extra = sum(any(r.get("active") and r.get("state") == "streaming" and not match(r["slot"])
                    for r in (x.get("pg") or {}).get("slots") or []) for x in window)
    out = {"verdict": None, "notes": []}
    need = 0.9 * len(window)
    if not rows or len(rows) < need:
        invalid.append(f"the slot was seen in {len(rows)} of {len(window)} seconds")
    tail = [(x, r) for x, r in rows if x["t"] > end - 10]
    if len(tail) < 8:
        invalid.append(f"the slot was seen in only {len(tail)} of the last 10 seconds")
    if extra:
        invalid.append(f"another slot was streaming in {extra} seconds")
    # A pid with a new start time is a new process, even if the number repeats.
    senders = {(r["pid"], ((x.get("walsenders") or {}).get(str(r["pid"])) or {}).get("start")) for x, r in rows}
    if len({p for p, _ in senders}) > 1 or len({st for _, st in senders if st is not None}) > 1:
        invalid.append("the sender restarted during the run")
    if result.get("reader_running") is False or result.get("streamgres_died"):
        invalid.append("the reader died")
    committed = result["per_second"]["committed"]
    slow = sum(c < 0.8 * result["target_rate"] for c in committed)
    if slow > 0.05 * len(committed):
        invalid.append(f"writes fell below 80% of the target in {slow} of {len(committed)} seconds")

    def rate(pairs):
        # Weighted over the seconds that have data on both sides; with its coverage.
        pairs = [(a, b) for a, b in pairs if a is not None and b is not None]
        took = sum(b[0] - a[0] for a, b in pairs)
        over = sum(b[1] - a[1] for a, b in pairs)
        return (took / over if over > 0 else None), len(pairs)

    if rows:
        wal_rate = (rows[-1][0]["pg"]["flushed"] - rows[0][0]["pg"]["flushed"]) / max(rows[-1][0]["t"] - rows[0][0]["t"], 1)
        per_s = lambda b: b / wal_rate if wal_rate > 0 else float("inf")
        backlog = [max(0.0, x["pg"]["flushed"] - r["sent"]) for x, r in rows]
        unflushed = [max(0.0, x["pg"]["wal"] - x["pg"]["flushed"]) for x, r in rows]
        unconfirmed = [max(0.0, r["sent"] - (r["confirmed"] or 0)) for x, r in rows]
        end_mean = sum(max(0.0, x["pg"]["flushed"] - r["sent"]) for x, r in tail) / max(len(tail), 1)
        out.update(wal_mb_s=round(wal_rate / 1e6, 1), backlog_max_s=round(per_s(max(backlog)), 3),
                   backlog_end_s=round(per_s(end_mean), 3),
                   seconds_over_quarter_s=sum(per_s(b) > 0.25 for b in backlog),
                   backlog_max_mb=round(max(backlog) / 1e6, 2), unflushed_max_mb=round(max(unflushed) / 1e6, 2),
                   unconfirmed_max_mb=round(max(unconfirmed) / 1e6, 2))
        # After the window: the first sample in which the sender had sent all flushed WAL.
        after = [x for x in result["samples"] if end < x["t"] <= end + 60 and ours(x)]
        if not after:
            invalid.append("no samples after the window, so whether the sender caught up is unknown")
        done = next((x["t"] - end for x in after if x["pg"]["flushed"] - ours(x)["sent"] < 1e6), None)
        out["sender_drained_s"] = None if done is None else round(done, 1)

        # The sender's CPU from its /proc counters, the whole reader core, and the reader's cgroup.
        pid = str(rows[0][1]["pid"])
        tck = window[0].get("clk_tck") or 0
        ticks = lambda x: ((x["t"], x["walsenders"][pid]["ticks"] / tck)
                           if tck and pid in (x.get("walsenders") or {}) else None)
        core = int(result["cores"]["streamgres"].partition("-")[0])
        busy = lambda x: (tuple(x["cores"][core]) if x.get("cores") and len(x["cores"]) > core else None)
        own = lambda x: ((x["t"], x["streamgres"]["cpu_us"] / 1e6)
                         if (x.get("streamgres") or {}).get("cpu_us") is not None else None)
        flip = lambda f: (lambda x: None if f(x) is None else (f(x)[1], f(x)[0]))
        for name, get in (("sender_cores", flip(ticks)), ("reader_core_busy", busy), ("reader_process_cores", flip(own))):
            # (amount, elapsed) per sample: CPU-seconds over seconds, or busy over total counter time.
            value, n = rate((get(a), get(b)) for a, b in zip(window, window[1:]))
            out[name] = None if value is None else round(value, 2)
            if n < 0.9 * (len(window) - 1):
                invalid.append(f"{name.replace('_', ' ')} measured in only {n} of {len(window) - 1} seconds")
        each = [(get(b)[0] - get(a)[0]) / (get(b)[1] - get(a)[1]) for a, b in zip(window, window[1:])
                for get in [flip(ticks)] if get(a) and get(b) and get(b)[1] > get(a)[1]]
        out["sender_cores_max"] = round(max(each), 2) if each else None
    out["committed"] = result.get("committed_rate")
    if invalid:
        out.update(verdict="not valid", notes=invalid)
    elif out["backlog_end_s"] > 0.05 or out["sender_drained_s"] is None:
        out["verdict"] = "sender fell behind"
    elif out["backlog_max_s"] > 0.25:
        out["verdict"] = "sender spiked, recovered"
    else:
        out["verdict"] = "sender kept up"
    return out
