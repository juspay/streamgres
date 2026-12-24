# Data for the website charts: the Limit tab's points, plus Streamgres's own end_to_end timer
# (feed decoding a transaction -> the poke carrying it fully written to the client's socket).
import json, sys
from pathlib import Path
from statistics import median
from report import limit_tab

R = Path("results")
t = limit_tab(R)

def inside(r):
    s = [x for x in r["samples"] if x.get("sg") and x["sg"].get("stages")]
    e = s[-1]["sg"]["stages"]["end_to_end"]
    return [e["p50_us"] / 1000, e["p90_us"] / 1000, e["p99_us"] / 1000]

def add_inside(points, runs):
    for p in points:
        got = [inside(r) for x, r, valid in runs if x == p["x"] and valid]
        p["in_p50"], p["in_p90"], p["in_p99"] = (median(g[i] for g in got) for i in range(3))

from judge import judge
want = {"writers": 64, "channels": 100, "viewers": 2, "batch": 1}
rate_runs = []
for path in [*(R / "one-core" / "raw").glob("*.json"), *(R / "pg-only" / "raw").glob("sg-*.json"),
             *(R / "pg-only-2" / "raw").glob("sg-*.json"), *(R / "sampler-ab" / "raw").glob("*.json")]:
    r = json.loads(path.read_text())
    if ({k: r.get(k, 1 if k == "batch" else None) for k in want} != want or r["cores"]["streamgres"] != "0"
            or r.get("synchronous_commit") != "off"):
        continue
    rate_runs.append((int(r["target_rate"]), r, judge(r)["verdict"] != "not valid"))
mixed_runs = [(r["viewers"], r, judge(r)["verdict"] != "not valid")
              for r in (json.loads(p.read_text()) for p in (R / "one-core-mixed" / "raw").glob("*.json"))]
add_inside(t["points"], rate_runs)
add_inside(t["clients"]["mixed"]["points"], mixed_runs)
keys = ("x", "p50", "p90", "p99", "in_p50", "in_p90", "in_p99", "kept", "valid", "all_keep_up", "whole", "own")
slim = lambda P: [{k: p.get(k) for k in keys} for p in P]
json.dump({"rate": slim(t["points"]), "mixed": slim(t["clients"]["mixed"]["points"])}, open(sys.argv[1], "w"))
