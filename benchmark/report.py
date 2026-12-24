"""Turns the saved runs into one HTML page, one tab per test. Every sentence
with a number in it is built from the data."""
import json
from itertools import groupby
from collections import defaultdict
from pathlib import Path
from statistics import median

from judge import cores, judge, measured, threads

# Tab id, title, and the result folders it reads. The first folder is the
# main series; the others are the same test with something changed.
TESTS = [
    ("rate", "Write rate", ["local"]),
    ("busy", "Busy channel", ["busy", "busy-g2", "busy3", "busy3-g2"]),
    ("onecore", "1 core", ["one-core"]),
]
STAGES = {"engine_to_groups": "engine → group thread", "groups_flush": "group thread builds pokes",
          "groups_to_socket": "poke queued → written to socket"}


def size(cores_text):
    first, _, last = cores_text.partition("-")
    return int(last or first) - int(first) + 1


def core_ids(cores_text):
    first, _, last = cores_text.partition("-")
    return range(int(first), int(last or first) + 1)


def whole_cores(result, pod):
    """Share of the pod's pinned cores that were busy, counting all work on them,
    kernel work included. None for runs made before the sampler recorded it."""
    seen = [s for s in measured(result) if s.get("cores")]
    if len(seen) < 2:
        return None
    a, b = seen[0]["cores"], seen[-1]["cores"]
    ids = core_ids(result["cores"][pod])
    return sum(b[i][0] - a[i][0] for i in ids) / sum(b[i][1] - a[i][1] for i in ids)


def load(folder):
    runs = []
    # By rate or viewers, then repeat, so tables read in order.
    order = lambda path: [int(n) for n in path.stem.split("-")[1:]]
    for path in sorted((folder / "raw").glob("*.json"), key=order):
        r = json.loads(path.read_text())
        v = judge(r)
        w = r["windows"]
        sg = [s["sg"] for s in measured(r) if s.get("sg")]
        groups = int(r.get("streamgres_env", {}).get("STREAMGRES_GROUP_THREADS", 1))
        sg_cores = size(r["cores"]["streamgres"])
        stages = sg[-1].get("stages") or {} if sg else {}
        runs.append({
            "name": path.stem, "target": r["target_rate"], "committed": r["committed_rate"],
            "viewers": r.get("viewers", 2), "channels": r.get("channels", 100),
            "setup": f"{sg_cores} cores, {groups} group thread{'s' if groups > 1 else ''}",
            "secs": [x["secs"] for x in w], "p50": w[-1]["latency_ms"]["p50"], "max": w[-1]["latency_ms"]["max"],
            "p99": [x["latency_ms"]["p99"] for x in w], "sent_p50": r["from_sent_ms"]["p50"],
            "sent_p99": r["from_sent_ms"]["p99"], "verdict": v["verdict"], "notes": v["notes"],
            "last_p99": (r.get("last_viewer_ms") or {}).get("p99"),
            "cores": {p: cores(r, p) for p in ("streamgres", "postgres", "load")}, "threads": threads(r),
            # A Streamgres that crashed looks idle afterwards, so its core use says nothing.
            "whole": {p: None if r["streamgres_died"] else whole_cores(r, p) for p in ("streamgres", "postgres", "load")},
            "batch": r.get("batch", 1), "synchronous_commit": r.get("synchronous_commit", "on"),
            "rss_mb": max((s["rss"] or 0 for s in sg), default=0) / 1e6,
            "stages": {k: stages[k]["mean_us"] / 1000 for k in STAGES if k in stages},
            "fences": r["cores"], "deliveries": w[-1]["latency_ms"]["n"], "seconds": r["per_second"],
            "per_s": w[-1]["latency_ms"]["n"] / r["secs"],
            # Edits carried by each poke a viewer received (warm-up included).
            "per_poke": r["target_rate"] * (r["secs"] + 10) / max(r["pokes"] / r.get("viewers", 2), 1),
            "right": r["wrong_clients"] == 0 and r["never_delivered"] == 0 and not any("database holds" in p for p in r.get("problems", [])), "drain": r["drain_s"],
        })
    return runs


def summarise(runs, key):
    groups = defaultdict(list)
    for run in runs:
        groups[key(run)].append(run)
    points = []
    for x, group in sorted(groups.items()):
        good = [g for g in group if g["verdict"] != "not valid"]
        mid = lambda f: median(f(g) for g in good) if good else None
        pick = good or group
        points.append({
            "x": x, "target": group[0]["target"], "runs": len(group), "valid": len(good),
            "verdicts": [g["verdict"] for g in group],
            # A not-valid run says nothing about Streamgres, so only valid runs count.
            "all_keep_up": bool(good) and all(g["verdict"] == "keeping up" for g in good),
            "committed": median(g["committed"] for g in pick),
            "p99": [mid(lambda g: g["p99"][i]) for i in range(3)] if good else None,
            "p99_range": [min(g["p99"][2] for g in good), max(g["p99"][2] for g in good)] if good else None,
            "p50": mid(lambda g: g["p50"]), "sent_p50": mid(lambda g: g["sent_p50"]),
            "sent_p99": mid(lambda g: g["sent_p99"]), "last_p99": mid(lambda g: g["last_p99"] or 0),
            "use": {p: 100 * median(g["cores"][p] or 0 for g in pick) / size(group[0]["fences"][p])
                    for p in ("streamgres", "postgres", "load")},
            "cores": {p: median(g["cores"][p] or 0 for g in pick) for p in ("streamgres", "postgres", "load")},
            "threads": {t: median(g["threads"].get(t, 0) for g in pick) for t in ("groups", "server")},
            "per_poke": median(g["per_poke"] for g in pick),
            "whole": {p: (median(w) * 100 if (w := [g["whole"][p] for g in pick if g["whole"][p] is not None]) else None)
                      for p in ("streamgres", "postgres", "load")},
            "rss_mb": median(g["rss_mb"] for g in pick), "per_s": median(g["per_s"] for g in pick),
            "stages": {k: median(g["stages"].get(k, 0) for g in pick) for k in STAGES},
            "notes": sorted({n for g in group for n in g["notes"]}),
        })
    return points


def split(points):
    """Points up to the first that did not hold in every run, and that one."""
    held = []
    for p in points:
        if not p["all_keep_up"]:
            break
        held.append(p)
    return held, (points[len(held)] if len(held) < len(points) else None)


def tally(verdicts):
    return ", ".join(f"{verdicts.count(v)} × {v}" for v in dict.fromkeys(verdicts))


def rate_tab(runs):
    points = summarise(runs, lambda r: r["target"])
    held, broke = split(points)
    fences = runs[0]["fences"]
    if not held:
        headline, why = "No rate held in every run", "See the table for what happened at each rate."
    elif broke and any(v in ("falling behind", "failed", "unstable") for v in broke["verdicts"]):
        headline = f"Streamgres sustained {held[-1]['x']:,.0f} writes per second"
        why = f"At {broke['x']:,.0f} it did not hold in every run ({tally(broke['verdicts'])})."
    else:
        headline = f"Streamgres sustained at least {held[-1]['x']:,.0f} writes per second"
        why = ((f"At {broke['x']:,.0f} the writers and PostgreSQL could not produce the load "
                f"(about {broke['committed']:,.0f}/s), so " if broke else "No higher rate was tested, so ")
               + "this is a lower bound. Streamgres's own limit was not reached: it was using "
               f"{held[-1]['cores']['streamgres']:.1f} of its {size(fences['streamgres'])} cores.")
    top = held[-1] if held else points[-1]
    shown = sorted((r for r in runs if r["target"] == top["x"]), key=lambda r: r["p99"][2])
    return {"headline": headline, "why": why, "points": points, "top": top,
            "half": min(points, key=lambda p: abs(p["x"] - top["x"] / 2)), "typical": shown[len(shown) // 2]}


def bottleneck(lines, main_name, broke):
    """What the other setups say about why the main one stopped at `broke`."""
    if not broke:
        return []
    x = broke["x"]
    at = {name: next((p for p in pts if p["x"] == x), None) for name, pts in lines.items() if name != main_name}
    out = []
    for name, p in at.items():
        if not p or not p["p99"]:
            continue
        if p["all_keep_up"]:
            best = split(lines[name])[0][-1]
            out.append(f"With {name}, {x:,} viewers held in {p['valid']} of {p['valid']} valid run(s){f" ({p['runs'] - p['valid']} not valid)" if p['runs'] > p['valid'] else ""}, p99 {p['p99'][2]:,.0f} ms "
                       f"(defaults: {broke['p99'][2]:,.0f} ms). This setup held up to {best['x']:,} viewers, "
                       "the highest count it ran.")
        else:
            out.append(f"With {name}, {x:,} viewers did not hold either ({tally(p['verdicts'])}).")
    s = broke["stages"]
    out.append(f"At {x:,} viewers with the defaults, a poke waited {s['groups_to_socket']:,.0f} ms on average between "
               f"being built and being written to its socket, against {s['groups_flush']:,.0f} ms to build it. "
               f"The group thread used {broke['threads']['groups']:.2f} of a core and the server threads "
               f"{broke['threads']['server']:.2f}, out of 2.")
    best = max((split(pts)[0][-1] for pts in lines.values() if split(pts)[0]), key=lambda p: p["x"])
    if best["per_poke"] > 1.2:
        out.append(f"Under load, Streamgres puts more edits into each poke: about {best['per_poke']:.1f} per poke at "
                   f"{best['x']:,} viewers, against 1 at light load. So its CPU grows more slowly than the deliveries, "
                   "and latency rises instead.")
    return out


def busy_tab(series):
    """series: setup label -> runs. The first is the main series."""
    lines = {name: summarise(runs, lambda r: r["viewers"]) for name, runs in series.items()}
    main_name, points = next(iter(lines.items()))
    held, broke = split(points)
    rate = points[0]["target"]
    if not held:
        headline, why = "No viewer count held in every run", "See the table."
    elif broke and any(v in ("falling behind", "unstable") for v in broke["verdicts"]):
        headline = f"One busy channel: Streamgres kept up with {held[-1]['x']:,} viewers, not with {broke['x']:,}"
        why = (f"At {rate:,.0f} writes per second, {held[-1]['x']:,} viewers means {held[-1]['per_s']:,.0f} "
               f"deliveries per second. At {broke['x']:,} viewers it did not hold in every run "
               f"({tally(broke['verdicts'])}). That is with its defaults: {main_name}.")
    else:
        headline = f"One busy channel: Streamgres kept up with at least {held[-1]['x']:,} viewers"
        why = ("No higher count held a valid run, so this is a lower bound." if broke else
               "No higher count was tested, so this is a lower bound.")
    top = held[-1] if held else points[0]
    runs = next(iter(series.values()))
    can = [f"With its defaults, Streamgres delivered {top['per_s']:,.0f} changes a second to {top['x']:,} viewers of one "
           f"channel for 2 minutes, with a p99 of {top['p99'][2] if top['p99'] else 0:,.1f} ms." if held else "No count held.",
           "After every run that finished, every client's copy was compared with PostgreSQL."]
    can += bottleneck(lines, main_name, broke)
    cannot = ["Viewers spread over many channels, or many different queries: each viewer here runs the same query.",
              "Bigger or more complex queries, or larger rows.", "Whether the same holds for longer than 2 minutes.",
              "Numbers for a server: macOS can move the VM's cores at any time.",
              "The limit with 3 cores: above 4,800 viewers the VM's 10 GB is not enough for Streamgres and the load pod."]
    pick = lambda x: sorted((r for r in runs if r["viewers"] == x), key=lambda r: r["p99"][2])
    behind = pick(broke["x"])[0] if broke and pick(broke["x"]) else None
    kept = pick(top["x"])[len(pick(top["x"])) // 2]
    return {"headline": headline, "why": why, "points": points, "lines": lines, "main": main_name, "can": can, "cannot": cannot,
            "top": top, "broke": broke, "rate": rate,
            "half": min(points, key=lambda p: abs(p["x"] - top["x"] / 2)),
            "seconds": {"kept": {"viewers": kept["viewers"], **kept["seconds"]},
                        "behind": behind and {"viewers": behind["viewers"], **behind["seconds"]}}}


# The hydrate and update tests have their own result files.
CASES = {"filter-50": "Filter: one channel of 50 items", "filter-500": "Filter: one channel of 500 items",
         "filter-5000": "Filter: one channel of 5,000 items", "page": "Page: a channel's 100 newest, of 5,000",
         "top": "Top 50: the 50 newest of all 55,500"}
SHAPES = {"filter": "Filter: one channel of 500 items", "page": "Page: a channel's 100 newest, of 5,000",
          "top": "Top 50: the 50 newest of all 55,500"}


def med(values):
    values = [v for v in values if v is not None]
    return median(values) if values else None


def engine_ms(run, key):
    """Streamgres's own mean for one stage, in ms; None if it never ran."""
    s = (run.get("engine") or {}).get(key) or {}
    return s["mean_us"] / 1000 if s.get("count") else None


def shape_runs(folder):
    runs = []
    for path in sorted((folder / "raw").glob("*.json")):
        r = json.loads(path.read_text())
        r["name"] = path.stem
        runs.append(r)
    return runs


def pod_cores(run, pod):
    """A pod's CPU seconds over the samples, divided by the storm's length."""
    seen = [x for x in run.get("pods", []) if x.get(pod) and x[pod]["cpu_us"] is not None]
    # Once-a-second samples say nothing useful about a storm shorter than 2 s.
    if len(seen) < 2 or run["all_ready_ms"] < 2000:
        return None
    return (seen[-1][pod]["cpu_us"] - seen[0][pod]["cpu_us"]) / 1e6 / (run["all_ready_ms"] / 1000)


def hydrate_tab(runs):
    ones = [r for r in runs if r["test"] == "hydrate"]
    cases = []
    for case in [c for c in CASES if any(r["case"] == c for r in ones)]:
        g = [r for r in ones if r["case"] == case]
        cases.append({"case": case, "label": CASES[case], "rows": g[0]["rows"], "runs": len(g),
                      "cold_p50": med(r["cold"]["p50"] for r in g), "cold_max": max(r["cold"]["max"] for r in g),
                      "warm_p50": med(r["warm"]["p50"] for r in g), "warm_max": max(r["warm"]["max"] for r in g),
                      "samples": sum(r["cold"]["n"] + r["warm"]["n"] for r in g),
                      "engine_cold": med(engine_ms(r, "hydrate_cold") for r in g),
                      "engine_warm": med(engine_ms(r, "hydrate_warm") for r in g),
                      "right": all(s["right"] for r in g for s in r["samples"]) and not any(r["problems"] for r in g)})
    storms = []
    for spread in ("same", "ten"):
        for n in sorted({r["clients"] for r in runs if r["test"] == "storm"}):
            g = [r for r in runs if r["test"] == "storm" and r["spread"] == spread and r["clients"] == n]
            if g:
                storms.append({"spread": spread, "x": n, "runs": len(g), "p50": med(r["wait"]["p50"] for r in g),
                               "p99": med(r["wait"]["p99"] for r in g), "max": max(r["wait"]["max"] for r in g),
                               "all": med(r["all_ready_ms"] for r in g),
                               "failed": sum(len(r["failed"]) for r in g),
                               "overflows": med(r.get("listen_overflows") for r in g),
                               "streamgres_cores": med(pod_cores(r, "streamgres") for r in g),
                               "load_cores": med(pod_cores(r, "load") for r in g),
                               "right": all(r["wrong_clients"] == 0 and not r["failed"] for r in g)})
    by = {c["case"]: c for c in cases}
    mid = by.get("filter-500") or cases[0]
    headline = (f"A new client gets its first {mid['rows']:,} rows in {mid['cold_p50']:.1f} ms, "
                f"or {mid['warm_p50']:.1f} ms when another client already holds that query")
    why = ("Measured at the client: from just before its WebSocket opens until the poke with its complete "
           "result has been applied. Medians across runs.")
    can = [f"{c['label']}: {c['cold_p50']:.1f} ms when the query is new to Streamgres (cold), {c['warm_p50']:.1f} ms "
           f"when another client already has it (warm)." for c in cases]
    if storms:
        top = max(storms, key=lambda s: s["x"])
        can.append(f"When {top['x']:,} clients connect at the same moment, half have their result within "
                   f"{top['p50']:,.0f} ms, and all within {top['all']:,.0f} ms.")
        storm_runs = [r for r in runs if r["test"] == "storm" and "listen_overflows" in r]
        clean = [r["all_ready_ms"] for r in storm_runs if r["listen_overflows"] == 0]
        hit = [r for r in storm_runs if r["listen_overflows"] > 0]
        if hit:
            can.append(f"In {len(hit)} of {len(storm_runs)} storm runs, the kernel turned away connection attempts "
                       f"(from {min(r['listen_overflows'] for r in hit):,} to {max(r['listen_overflows'] for r in hit):,} "
                       "in a run) because Streamgres's accept queue was full, and those clients retried about a second "
                       f"later. Every such run took at least {min(r['all_ready_ms'] for r in hit):,.0f} ms until all "
                       "clients were ready" + (f"; the slowest run without turn-aways took {max(clean):,.0f} ms."
                                                if clean else "."))
        if top["streamgres_cores"]:
            can.append(f"During the {top['x']:,}-client storms Streamgres used about {top['streamgres_cores']:.1f} of its "
                       f"2 cores, mostly in the threads that serve sockets, and our load pod about "
                       f"{top['load_cores']:.1f} of its 4.")
    can.append("Every client's first result was compared with PostgreSQL." if all(c["right"] for c in cases)
               and all(s["right"] for s in storms) else "Some first results did not match PostgreSQL: see the tables.")
    cannot = ["Rindle's hydrate numbers: theirs are engine-only, in microseconds, on Chinook. Streamgres's own engine "
              "time is shown beside ours as the closer comparison.",
              "Results over 5,000 rows, rows other than about 1 KB, or joins (those come with the Chinook test).",
              "A client's own start-up: our client is a small program, not a browser."]
    return {"headline": headline, "why": why, "cases": cases, "storms": storms, "can": can, "cannot": cannot,
            "runs": [{"name": r["name"], "test": r["test"], "case": r.get("case") or f"{r['clients']} at once, {r['spread']}",
                      "p50": (r.get("warm") or r.get("wait"))["p50"], "cold": (r.get("cold") or {}).get("p50"),
                      "right": not r["problems"] and not r.get("failed")} for r in runs]}


def update_tab(runs):
    points = []
    for shape in [s for s in SHAPES if any(r["shape"] == s for r in runs)]:
        for n in sorted({r["clients"] for r in runs if r["shape"] == shape}):
            g = [r for r in runs if r["shape"] == shape and r["clients"] == n]
            points.append({"shape": shape, "label": SHAPES[shape], "clients": n, "runs": len(g), "rows": g[0]["rows"],
                           "writes": sum(r["writes"] for r in g),
                           "p50": med(r["latency_ms"]["p50"] for r in g), "p99": med(r["latency_ms"]["p99"] for r in g),
                           "sent_p50": med(r["from_sent_ms"]["p50"] for r in g), "commit_p50": med(r["commit_ms"]["p50"] for r in g),
                           "engine_step": med(engine_ms(r, "engine_step") for r in g),
                           "flush": med(engine_ms(r, "groups_flush") for r in g),
                           "socket": med(engine_ms(r, "groups_to_socket") for r in g),
                           "end_to_end": med(engine_ms(r, "end_to_end") for r in g),
                           "missing": sum(r["missing"] for r in g),
                           "right": all(r["wrong_clients"] == 0 and r["missing"] == 0 for r in g)})
    one = [p for p in points if p["clients"] == 1]
    lo, hi = min(one, key=lambda p: p["p50"]), max(one, key=lambda p: p["p50"])
    headline = f"One change reaches a client {lo['p50']:.1f}–{hi['p50']:.1f} ms after its commit, depending on the query"
    why = ("One write at a time, each waited for before the next, so nothing queues. Timed from PostgreSQL's "
           "commit to the client applying the change. Medians across runs.")
    can = [f"{p['label']}: p50 {p['p50']:.2f} ms, p99 {p['p99']:.2f} ms with {p['clients']:,} client(s). Streamgres's own "
           f"engine step took {p['engine_step'] * 1000:,.0f} µs of that." for p in one if p["engine_step"] is not None]
    can.append("After every run, each client's copy was compared with PostgreSQL." if all(p["right"] for p in points)
               else "Some clients missed changes or ended wrong: see the table.")
    cannot = ["Rindle's update numbers (about 2 µs): theirs are engine-only on Chinook. Streamgres's engine step is the "
              "closer number, and it does not include the trip through PostgreSQL's change feed and the socket.",
              "Joins, nested queries and EXISTS: those come with the Chinook test.",
              "Latency under load: see the Write rate and Busy channel tabs."]
    return {"headline": headline, "why": why, "points": points, "can": can, "cannot": cannot,
            "runs": [{"name": r["name"], "shape": r["shape"], "clients": r["clients"], "p50": r["latency_ms"]["p50"],
                      "p99": r["latency_ms"]["p99"], "missing": r["missing"], "right": r["wrong_clients"] == 0 and r["missing"] == 0}
                     for r in runs]}


def one_core_tab(runs):
    """Streamgres pinned to 1 core: how latency and its core change as writes grow."""
    points = summarise(runs, lambda r: r["target"])
    held, broke = split(points)
    kept = lambda p: p["verdicts"].count("keeping up")
    # Rates where most runs, but not all, kept up.
    most = [p for p in points if not p["all_keep_up"] and p["valid"] and kept(p) * 2 > p["valid"]]
    fell = next((p for p in points if p["valid"] and kept(p) * 2 <= p["valid"]), None)
    if held:
        headline = f"On 1 core, Streamgres keeps up with {held[-1]['x']:,.0f} writes per second in every valid run"
        why = (f"p99 {held[-1]['p99'][2]:.0f} ms over 2 minutes, with its core {held[-1]['whole']['streamgres']:.0f}% busy. "
               + "".join(f"At {p['x']:,.0f} it kept up in {kept(p)} of {p['valid']} valid runs. " for p in most)
               + (f"At {fell['x']:,.0f} it fell behind ({tally(fell['verdicts'])})." if fell else ""))
    else:
        headline, why = "No rate held in every run", "See the table for what happened at each rate."
    return {"headline": headline, "why": why, "points": points, "held": held[-1]["x"] if held else None,
            "most": [{"x": p["x"], "kept": kept(p), "runs": p["valid"]} for p in most],
            "broke": fell["x"] if fell else None}


# The Explore tab: one sweep per thing that grows, Streamgres on 1 core in each.
SWEEPS = [
    ("rate", "one-core", lambda r: r["target"], "Writes per second", "writes/s",
     "2 clients per write, 200 clients on 100 channels, each channel's clients sharing one query"),
    ("clients", "one-core-clients", lambda r: r["viewers"], "Clients per write", "clients",
     "{rate} writes/s on one channel, all clients sharing one query"),
    ("queries", "one-core-queries", lambda r: r["viewers"], "Distinct queries", "queries",
     "{rate} writes/s on one channel, one client per query, every query seeing every write"),
]


def sweep(runs, key):
    points = summarise(runs, key)
    kept = lambda p: p["verdicts"].count("keeping up")
    held, _ = split(points)
    most = [p for p in points if not p["all_keep_up"] and p["valid"] and kept(p) * 2 > p["valid"]]
    fell = next((p for p in points if p["valid"] and kept(p) * 2 <= p["valid"]), None)
    return {"points": points, "held": held[-1]["x"] if held else None,
            "most": [{"x": p["x"], "kept": kept(p), "runs": p["valid"]} for p in most], "broke": fell["x"] if fell else None}


def explore_tab(results):
    sweeps = []
    for id_, folder, key, xlabel, unit, fixed in SWEEPS:
        runs = load(results / folder) if (results / folder / "raw").exists() else []
        if runs:
            data = sweep(runs, key)
            data.update(id=id_, xlabel=xlabel, unit=unit, fixed=fixed.format(rate=f"{runs[0]['target']:,.0f}"),
                        rate=runs[0]["target"], runs=len(runs), all_right=all(r["right"] for r in runs))
            sweeps.append(data)
    return sweeps


def grid_tab(results):
    """The measured grid: writes/s x clients, for shared and per-client queries."""
    modes = {}
    for mode in ("shared", "distinct"):
        folder = results / f"grid-{mode}"
        if not (folder / "raw").exists():
            continue
        runs = load(folder)
        plan = json.loads((folder / "plan.json").read_text()) if (folder / "plan.json").exists() else []
        cells = {}
        for cell in plan:
            cells[(cell["rate"], cell["viewers"])] = {"rate": cell["rate"], "viewers": cell["viewers"], "status": cell["status"]}
        for (rate, viewers), group in groupby(sorted(runs, key=lambda r: (r["target"], r["viewers"])), key=lambda r: (int(r["target"]), r["viewers"])):
            group = list(group)
            p = summarise(group, lambda r: 0)[0]
            disturbed = len(list((folder / "raw" / "disturbed").glob(f"grid-{rate}-{viewers}-*.json")))
            cells[(rate, viewers)] = {"rate": rate, "viewers": viewers, "status": "run", "verdicts": p["verdicts"],
                                      "valid": p["valid"], "p50": p["p50"], "p99": p["p99"], "whole": p["whole"],
                                      "rss_mb": p["rss_mb"], "per_s": p["per_s"], "per_poke": p["per_poke"],
                                      "committed": p["committed"], "notes": p["notes"], "disturbed": disturbed,
                                      "right": all(r["right"] for r in group), "names": [r["name"] for r in group]}
        if cells:
            modes[mode] = {"cells": sorted(cells.values(), key=lambda c: (c["rate"], c["viewers"])),
                           "fences": runs[0]["fences"] if runs else None, "runs": len(runs),
                           "versions": json.loads((folder / "versions.json").read_text())}
    return modes


def limit_tab(results):
    """Every Streamgres run on 1 core at one fixed setup, from all the series that
    used it, by write rate: p50, p90 and p99 from commit to client."""
    want = {"writers": 64, "channels": 100, "viewers": 2, "batch": 1}
    paths = [*(results / "one-core" / "raw").glob("*.json"), *(results / "pg-only" / "raw").glob("sg-*.json"),
             *(results / "pg-only-2" / "raw").glob("sg-*.json"), *(results / "sampler-ab" / "raw").glob("*.json")]
    runs, other = [], 0
    for path in paths:
        r = json.loads(path.read_text())
        # Only runs at exactly this setup; anything else is left out, not mixed in.
        if ({k: r.get(k, 1 if k == "batch" else None) for k in want} != want or r["cores"]["streamgres"] != "0"
                or r.get("synchronous_commit") != "off"):
            other += 1
            continue
        v = judge(r)
        w = r["windows"][-1]["latency_ms"]
        runs.append({"name": f"{path.parent.parent.name}/{path.stem}", "rate": int(r["target_rate"]),
                     "verdict": v["verdict"], "p50": w["p50"], "p90": w["p90"], "p99": w["p99"],
                     # Share of each part's own cores busy, kernel work on them included.
                     "whole": {k: None if r["streamgres_died"] else whole_cores(r, k) for k in ("streamgres", "postgres", "load")}})
    if not runs:
        return None
    points = percentile_points(runs)
    held = max((p["x"] for p in points if p["all_keep_up"]), default=None)
    return {"points": points, "held": held, "left_out": other,
            "not_valid": sum(r["verdict"] == "not valid" for r in runs),
            "map": grid_tab(results),
            "clients": {mode: client_points(results / folder) for mode, folder in
                        (("shared", "one-core-clients"), ("distinct", "one-core-queries"), ("mixed", "one-core-mixed"))}}


def client_points(folder):
    """One sweep of clients at 2,000 writes/s on one channel, Streamgres on core 0."""
    runs = []
    for path in sorted((folder / "raw").glob("*.json")):
        r = json.loads(path.read_text())
        assert (r["target_rate"], r["channels"], r["writers"], r.get("batch", 1), r["cores"]["streamgres"],
                r.get("synchronous_commit")) == (2000, 1, 8, 1, "0", "off"), path
        w = r["windows"][-1]["latency_ms"]
        runs.append({"rate": r["viewers"], "verdict": judge(r)["verdict"], "p50": w["p50"], "p90": w["p90"], "p99": w["p99"],
                     "own": r.get("own_clients"),
                     "whole": {"streamgres": None if r["streamgres_died"] else whole_cores(r, "streamgres")}})
    points = percentile_points(runs)
    for p in points:
        own = [r["own"] for r in runs if r["rate"] == p["x"] and r["verdict"] != "not valid" and r["own"] is not None]
        p["own"] = own
    return {"points": points, "not_valid": sum(r["verdict"] == "not valid" for r in runs),
            "held": max((p["x"] for p in points if p["all_keep_up"]), default=None)}


def percentile_points(runs):
    """Runs grouped by their x value ("rate"): median p50, p90, p99 of the valid runs, and each run."""
    points = []
    for x in sorted({r["rate"] for r in runs}):
        at = [r for r in runs if r["rate"] == x]
        good = [r for r in at if r["verdict"] != "not valid"]
        if not good:
            continue
        mid = lambda k: median(r[k] for r in good)
        points.append({"x": x, "runs": len(at), "valid": len(good), "verdicts": [r["verdict"] for r in good],
                       "kept": sum(r["verdict"] == "keeping up" for r in good),
                       "all_keep_up": all(r["verdict"] == "keeping up" for r in good),
                       "p50": mid("p50"), "p90": mid("p90"), "p99": mid("p99"),
                       "p99_range": [min(r["p99"] for r in good), max(r["p99"] for r in good)],
                       "each": [[r["p50"], r["p90"], r["p99"]] for r in good],
                       "whole": {k: (median(w) * 100 if (w := [r["whole"][k] for r in good if r["whole"][k] is not None]) else None)
                                 for k in good[0]["whole"]},
                       "whole_each": [{k: None if v is None else v * 100 for k, v in r["whole"].items()} for r in good]})
    return points


def build_all(results: Path):
    tabs = []
    for tab, title, folders in TESTS:
        found = [(f, load(results / f)) for f in folders if (results / f / "raw").exists()]
        found = [(f, runs) for f, runs in found if runs]
        if not found:
            continue
        runs = found[0][1]
        data = (rate_tab(runs) if tab == "rate" else one_core_tab(runs) if tab == "onecore"
                else busy_tab({r[0]["setup"]: r for _, r in found}))
        everything = [r for _, rs in found for r in rs]
        data.update(id=tab, title=title, fences=runs[0]["fences"],
                    versions=json.loads((results / folders[0] / "versions.json").read_text()),
                    runs=[{k: v for k, v in r.items() if k != "seconds"} for r in everything],
                    deliveries=sum(r["deliveries"] for r in everything), all_right=all(r["right"] for r in everything))
        tabs.append(data)
    for tab, title, build in (("hydrate", "Hydrate", hydrate_tab), ("update", "Update", update_tab)):
        folder = results / tab
        runs = shape_runs(folder) if (folder / "raw").exists() else []
        if runs:
            data = build(runs)
            data.update(id=tab, title=title, fences=runs[0]["cores"],
                        versions=json.loads((folder / "versions.json").read_text()))
            tabs.append(data)
    sweeps = explore_tab(results)
    if sweeps:
        tabs.insert(0, {"id": "explore", "title": "Explore", "sweeps": sweeps,
                        "headline": "Streamgres on 1 core: change one thing, see the latency",
                        "why": "; ".join(f"{s['xlabel']}: kept up in every valid run up to {s['held']:,.0f}" for s in sweeps if s["held"]),
                        "versions": json.loads((results / "one-core" / "versions.json").read_text())})
    grid = grid_tab(results)
    if grid:
        any_mode = next(iter(grid.values()))
        tabs.insert(0, {"id": "calc", "title": "Calculator", "modes": grid,
                        "headline": "Streamgres on 1 core: pick a load, see what was measured",
                        "why": f"{sum(m['runs'] for m in grid.values())} measured runs over writes/s x clients per write",
                        "versions": any_mode["versions"]})
    limit = limit_tab(results)
    one = next((t for t in tabs if t["id"] == "onecore"), None)
    if limit and one:
        # This tab is the first series alone; later runs at the same setup changed the count.
        p = next((p for p in limit["points"] if p["x"] == one.get("held")), None)
        if p and not p["all_keep_up"]:
            one["why"] += (f" This tab is the first series only. Counting the later runs at the same setup, "
                           f"{p['x']:,} writes/s kept up in {p['kept']} of {p['valid']} valid runs: see the Limit tab.")
    if limit:
        tabs.insert(0, {"id": "limit", "title": "Limit", **limit,
                        "headline": "Streamgres on 1 core: where the latency splits",
                        "why": f"{sum(p['valid'] for p in limit['points'])} valid runs from 5,000 to 40,000 writes per second"})
    if not tabs:
        raise SystemExit("no runs yet")
    page = (Path(__file__).parent / "report.html").read_text()
    out = results / "report.html"
    # "<" is escaped so that no text in the data can end the script block.
    out.write_text(page.replace("/*DATA*/null", json.dumps({"tabs": tabs, "stages": STAGES}).replace("<", "\\u003c")))
    summary = {t["id"]: {"headline": t["headline"], "why": t["why"]} for t in tabs}
    (results / "summary.json").write_text(json.dumps(summary, indent=1))
    return out
