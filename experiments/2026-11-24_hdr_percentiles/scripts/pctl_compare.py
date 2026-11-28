#!/usr/bin/env python3
"""Latency percentiles of two runs on one figure: the HdrHistogram view of the tail.

usage: pctl_compare.py <outfile> <labelA> <runA/exp> <labelB> <runB/exp> [width_in]

Reads the "[Hdr<OP>], <p>PercentileLatency(us), ..." block YCSB exports under
measurementtype=timeseries+hdrhistogram. Two panels, READ and UPDATE, sharing a y axis.

The x axis is the standard HdrHistogram percentile axis: 1/(1-p) on a log scale, so each
decade of rarity gets equal width and the tail is legible instead of crushed into the right
edge of a linear 0-100 axis.

ONE LINE PER CLIENT, not per run. The mean of two clients' p99s is not the p99 of their
union, so nothing here is averaged across clients: each client's own curve is drawn in its
run's colour, and the gap between two same-coloured lines is the client-to-client spread.
"""
import sys, os, re, glob

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

out = sys.argv[1]
runs = [(sys.argv[2], sys.argv[3]), (sys.argv[4], sys.argv[5])]
WIDTH = float(sys.argv[6]) if len(sys.argv) > 6 else 3.33
COMPACT = WIDTH < 4.0

PCT = re.compile(r"^\[Hdr(\w[\w-]*)\], ([\d.]+)(?:th|st|nd|rd)?PercentileLatency\(us\), ([\d.]+)")


def load(run):
    """[(client, {op: {percentile: ms}})]"""
    per = []
    for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*"))):
        if "load" in os.path.basename(f):
            continue
        d = {}
        for l in open(f, errors="ignore"):
            m = PCT.match(l)
            if m:
                d.setdefault(m.group(1), {})[float(m.group(2))] = float(m.group(3)) / 1000.0
        if d:
            per.append((os.path.basename(os.path.dirname(os.path.dirname(f))), d))
    if not per:
        raise SystemExit("no Hdr percentile block under %s -- was it run with "
                         "measurementtype=timeseries+hdrhistogram?" % run)
    return per


if os.environ.get("CMU_DIR"):
    import matplotlib.font_manager as fm
    for p in glob.glob(os.path.join(os.environ["CMU_DIR"], "*.ttf")):
        fm.fontManager.addfont(p)
    plt.rcParams["font.family"] = "CMU Serif"
    plt.rcParams["mathtext.fontset"] = "cm"
plt.rcParams["pdf.fonttype"] = plt.rcParams["ps.fonttype"] = 42

FS = 7.5 if COMPACT else 9
FS_SM = 6.5 if COMPACT else 8
COL = ("#0072B2", "#D55E00")
INK, MUTED = "#1a1a1a", "#555555"
OPS = ("READ", "UPDATE")

data = [(lab,) + (load(run),) for lab, run in runs]


def x(p):
    """The HdrHistogram percentile axis: 1/(1 - p/100)."""
    return 1.0 / (1.0 - min(p, 99.9999) / 100.0)


TICKS = [50, 90, 99, 99.9, 99.99]
fig, axes = plt.subplots(1, 2, figsize=(WIDTH, 1.5 if COMPACT else 1.95), sharey=True,
                         gridspec_kw={"wspace": 0.08})
print("%-18s %-6s %-7s %s" % ("run", "client", "op", "  ".join("p%-7g" % p for p in TICKS)))
top = 0.0
for ax, op in zip(axes, OPS):
    for i, (lab, per) in enumerate(data):
        for cli, d in per:
            if op not in d:
                continue
            ps = sorted(d[op])
            ax.plot([x(p) for p in ps], [d[op][p] for p in ps], color=COL[i], lw=1.1,
                    marker="o", ms=2.0, mew=0, zorder=3)
            top = max(top, max(d[op][p] for p in ps))
            print("%-18s %-6s %-7s %s" % (lab, cli, op,
                  "  ".join("%-8.2f" % d[op].get(p, float("nan")) for p in TICKS)))
    ax.set_xscale("log")
    ax.set_xticks([x(p) for p in TICKS])
    ax.set_xticklabels([("%g" % p) for p in TICKS])
    ax.set_xlim(x(50) * 0.97, x(99.99) * 1.03)
    # The end labels overhang the axis by half their width, and at two panels wide the left
    # panel's "99.99" landed on top of the right panel's "50". Anchor the outermost label of
    # each panel to its own end instead of centring it.
    for lbl, ha in zip(ax.get_xticklabels(),
                       ["left"] + ["center"] * (len(TICKS) - 2) + ["right"]):
        lbl.set_horizontalalignment(ha)
    ax.grid(color="#eeeeee", lw=0.5, zorder=0)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    for sp in ("left", "bottom"):
        ax.spines[sp].set_linewidth(0.6)
    ax.tick_params(labelsize=FS_SM, length=2.5, width=0.6)
    ax.set_title(op, fontsize=FS, color=INK, pad=2.5)
    ax.set_xlabel("Percentile", fontsize=FS, color=INK, labelpad=1.5)
# Log y. The interesting content spans 1.6 ms to 32 ms, and on a linear axis the p99.99 end
# flattens everything below p99 into the bottom fifth of the panel -- which is exactly where
# the two runs cross over.
axes[0].set_yscale("log")
axes[0].set_ylim(1.0, top * 1.35)
axes[0].set_yticks([1, 2, 5, 10, 20, 50])
axes[0].set_yticklabels(["1", "2", "5", "10", "20", "50"])
axes[0].yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
axes[0].set_ylabel("Latency (ms)", fontsize=FS, color=INK)
h = [Line2D([], [], color=COL[i], lw=1.1, marker="o", ms=2.0, mew=0, label=data[i][0])
     for i in range(len(data))]
axes[0].legend(handles=h, fontsize=FS_SM, loc="upper left", frameon=False, handlelength=1.4,
               borderpad=0.1, labelspacing=0.2, handletextpad=0.45)
fig.tight_layout(pad=0.3, w_pad=0.5)
for ext in ("pdf", "svg", "png"):
    fig.savefig(os.path.splitext(out)[0] + "." + ext, dpi=360, bbox_inches="tight",
                pad_inches=0.012)
print("\nwrote %s" % (os.path.splitext(out)[0] + ".{pdf,svg,png}"))
