# Website charts for the 1-core results: SVG and 2x PNG, light and dark.
import json, sys
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

data = json.load(open(sys.argv[1])); out = sys.argv[2]
THEMES = {
    "light": dict(bg="#ffffff", ink="#191919", muted="#666666", grid="#e6e6e4", axis="#c9c9c6",
                  s=["#257de0", "#f47230", "#00b894"], ok="#0a8a4a", warn="#e0a100", bad="#d83a34", a=0.08),
    "dark": dict(bg="#191919", ink="#efefef", muted="#9c9c9c", grid="#2c2c2c", axis="#4a4a4a",
                 s=["#338ced", "#e76624", "#00a888"], ok="#2fb36b", warn="#d28e05", bad="#ef5a52", a=0.14),
}
SETUP_RATE = "Streamgres on 1 CPU core · each write goes to 2 clients\nTime inside Streamgres: from reading a change from PostgreSQL to sending it to the client"
SETUP_CORE = "Streamgres on 1 CPU core · each write goes to 2 clients\nHow much of its one core Streamgres is using"
SETUP_MIX = "Streamgres on 1 CPU core · 2,000 writes per second · every client receives every write"

def state(p):
    return "ok" if p["kept"] == p["valid"] else "warn" if p["kept"] * 2 > p["valid"] else "bad"

LIMIT = 25000  # writes/s where Streamgres's one core runs out (most runs still held at 25,000-27,500; none from 30,000)

def limit_zone(ax, th, xmax, label_y, label_x=LIMIT + 600):
    ax.axvspan(LIMIT, xmax, color=th["bad"], alpha=th["a"], lw=0, zorder=0)
    ax.axvline(LIMIT, color=th["bad"], lw=1.5, ls=(0, (4, 3)), zorder=1)
    ax.text(label_x, label_y, "Limit reached:\nStreamgres's one core\nis too busy to keep up,\nso updates start to\nwait in line",
            color=th["bad"], fontsize=9.5, ha="left", va="top", weight="bold")

def bands(ax, P, th, xmax):
    # Each point's state covers the span halfway to its neighbours.
    xs = [p["x"] for p in P]
    edges = [0] + [(a + b) / 2 for a, b in zip(xs, xs[1:])] + [xmax]
    for p, l, r in zip(P, edges, edges[1:]):
        ax.axvspan(l, r, color=th[state(p)], alpha=th["a"], lw=0, zorder=0)

def frame(th, title, sub, xlabel, ylabel):
    fig, ax = plt.subplots(figsize=(8, 5), dpi=100)
    fig.patch.set_facecolor(th["bg"]); ax.set_facecolor(th["bg"])
    for s in ("top", "right"): ax.spines[s].set_visible(False)
    for s in ("left", "bottom"): ax.spines[s].set_color(th["axis"])
    ax.tick_params(which="both", colors=th["muted"], labelsize=10, length=0, pad=6)
    ax.grid(axis="y", color=th["grid"], lw=1); ax.set_axisbelow(True)
    ax.set_xlabel(xlabel, color=th["muted"], fontsize=10, labelpad=8)
    ax.set_ylabel(ylabel, color=th["muted"], fontsize=10, labelpad=8)
    fig.text(0.07, 0.95, title, color=th["ink"], fontsize=15, weight="bold", ha="left", va="top")
    fig.text(0.07, 0.895, sub, color=th["muted"], fontsize=9.5, ha="left", va="top")
    fig.subplots_adjust(left=0.12, right=0.97, top=0.79, bottom=0.26)
    return fig, ax

def legend(ax, th, handles, labels, rows=1):
    if rows == 2:  # matplotlib fills columns first: interleave so lines are row 1, states row 2
        n = len(handles) // 2
        handles = [h for pair in zip(handles[:n], handles[n:]) for h in pair]
        labels = [l for pair in zip(labels[:n], labels[n:]) for l in pair]
    lg = ax.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=len(labels) // rows,
                   frameon=False, fontsize=10, handlelength=1.6, columnspacing=1.6)
    for t in lg.get_texts(): t.set_color(th["ink"])

def pct_lines(ax, P, th):
    hs = []
    for i, k in enumerate(("p50", "p90", "p99")):
        hs += ax.plot([p["x"] for p in P], [p["in_" + k] for p in P], color=th["s"][i], lw=2, marker="o", ms=5,
                      mec=th["bg"], mew=1.5, zorder=3, label=k)
    return hs

def state_keys(th, which):
    from matplotlib.patches import Patch
    names = {"ok": "kept up in every run", "warn": "kept up in most runs", "bad": "fell behind"}
    return [Patch(color=th[k], alpha=min(1, th["a"] * 4)) for k in which], [names[k] for k in which]

ms = FuncFormatter(lambda v, _: f"{v:,.0f} ms" if v >= 1 else f"{v:g} ms")
k = FuncFormatter(lambda v, _: f"{v/1000:,.0f}k" if v else "0")

for name, th in THEMES.items():
    R, M = data["rate"], data["mixed"]
    # 1. Latency by writes/s
    fig, ax = frame(th, "How fast Streamgres delivers updates as writes grow", SETUP_RATE, "Writes per second", "Time per update (log scale)")
    xmax = 42500; limit_zone(ax, th, xmax, 90); hs = pct_lines(ax, R, th)
    ax.set_yscale("log"); ax.yaxis.set_major_formatter(ms); ax.set_ylim(0.1, 100); ax.set_xlim(0, xmax); ax.xaxis.set_major_formatter(k)
    legend(ax, th, hs, ["p50: half of updates are faster", "p90: 9 in 10 are faster", "p99: 99 in 100 are faster"])
    for ext in ("svg", "png"): fig.savefig(f"{out}/latency-by-writes-{name}.{ext}", dpi=200, facecolor=th["bg"], bbox_inches="tight", pad_inches=0.3)
    plt.close(fig)
    # 2. Core by writes/s
    fig, ax = frame(th, "How much of its core Streamgres uses as writes grow", SETUP_CORE, "Writes per second", "Core in use")
    limit_zone(ax, th, xmax, 30)
    hs = ax.plot([p["x"] for p in R], [p["whole"]["streamgres"] for p in R], color=th["s"][0], lw=2, marker="o", ms=5, mec=th["bg"], mew=1.5, zorder=3)
    ax.set_ylim(0, 100); ax.set_xlim(0, xmax); ax.xaxis.set_major_formatter(k)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:.0f}%"))
    legend(ax, th, hs, ["Share of Streamgres's one core in use"])
    for ext in ("svg", "png"): fig.savefig(f"{out}/core-by-writes-{name}.{ext}", dpi=200, facecolor=th["bg"], bbox_inches="tight", pad_inches=0.3)
    plt.close(fig)
    # 3. Mixed queries by clients
    fig, ax = frame(th, "How fast Streamgres delivers updates as clients grow", SETUP_MIX + " · each client randomly shares one query or has its own",
                    "Clients receiving each write", "Time per update")
    fig.texts[1].set_text(SETUP_MIX + "\nTime inside Streamgres: from reading a change from PostgreSQL to sending it to the client")
    hs = pct_lines(ax, M, th)
    ax.set_ylim(0, 20); ax.set_yticks(range(0, 21, 4)); ax.set_xlim(0, 310); ax.yaxis.set_major_formatter(ms)
    ax.annotate("No limit reached yet:\n300 clients is the most we tested", xy=(300, M[-1]["in_p99"]), xytext=(215, 18),
                color=th["muted"], fontsize=9, ha="center", arrowprops=dict(arrowstyle="-", color=th["axis"]))
    legend(ax, th, hs, ["p50: half of updates are faster", "p90: 9 in 10 are faster", "p99: 99 in 100 are faster"])
    for ext in ("svg", "png"): fig.savefig(f"{out}/latency-by-clients-mixed-{name}.{ext}", dpi=200, facecolor=th["bg"], bbox_inches="tight", pad_inches=0.3)
    plt.close(fig)
print("done")
