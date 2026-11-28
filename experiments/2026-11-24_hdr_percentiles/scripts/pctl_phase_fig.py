#!/usr/bin/env python3
"""Does the migration move the tail? p99 and p99.9 before / during / after, two runs.

usage: pctl_phase_fig.py <outfile> <percentiles_phases.csv> [width_in] [OP]

Reads the CSV pctl_phases.py writes (windowed reductions of the .hdr interval logs, which is
the only correct way to get a percentile over part of a run -- percentiles cannot be averaged).

Each bar is the WORSE of the two YCSB clients at that percentile, never their mean: the mean
of two p99s is not the p99 of the union. The two clients agree to within about 2% everywhere
here, and the thin cap on each bar marks the better one, so the pair is visible rather than
hidden behind a single number.
"""
import sys, os, csv, glob
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

out = sys.argv[1]
src = sys.argv[2]
WIDTH = float(sys.argv[3]) if len(sys.argv) > 3 else 3.33
OP = sys.argv[4] if len(sys.argv) > 4 else "READ"
COMPACT = WIDTH < 4.0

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
PHASES = ["before", "during", "after"]
SHOW = [("p99_ms", "p99"), ("p99.9_ms", "p99.9")]

vals = defaultdict(list)          # (run, phase, metric) -> [client values]
runs = []
for r in csv.DictReader(open(src)):
    if r["op"] != OP or r["phase"] not in PHASES:
        continue
    if r["run"] not in runs:
        runs.append(r["run"])
    for key, _ in SHOW:
        vals[(r["run"], r["phase"], key)].append(float(r[key]))
if len(runs) != 2:
    raise SystemExit("expected 2 runs in %s, found %s" % (src, runs))

fig, axes = plt.subplots(1, len(SHOW), figsize=(WIDTH, 1.45 if COMPACT else 1.85),
                         gridspec_kw={"wspace": 0.3})
W = 0.42
for ax_i, (ax, (key, title)) in enumerate(zip(axes, SHOW)):
    top = 0.0
    for i, run in enumerate(runs):
        xs = [j + (i - 0.5) * W for j in range(len(PHASES))]
        hi = [max(vals[(run, p, key)]) for p in PHASES]
        lo = [min(vals[(run, p, key)]) for p in PHASES]
        ax.bar(xs, hi, W * 0.78, color=COL[i], zorder=3, lw=0)
        # the better client, as a cap, so the pair is visible instead of averaged away
        ax.bar(xs, [0.12] * len(xs), W * 0.78, bottom=[v - 0.06 for v in lo],
               color="#ffffff", alpha=0.85, zorder=4, lw=0)
        for xx, v in zip(xs, hi):
            ax.text(xx, v, "%.1f" % v, ha="center", va="bottom", fontsize=FS_SM - 0.5,
                    color=INK, zorder=5)
        top = max(top, max(hi))
    ax.set_xticks(range(len(PHASES)))
    ax.set_xticklabels(PHASES, fontsize=FS_SM)
    ax.set_ylim(0, top * (1.42 if ax_i == 0 else 1.16))
    ax.set_title("%s %s" % (OP.capitalize(), title), fontsize=FS, color=INK, pad=2.5)
    ax.grid(axis="y", color="#eeeeee", lw=0.5, zorder=0)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    for sp in ("left", "bottom"):
        ax.spines[sp].set_linewidth(0.6)
    ax.tick_params(labelsize=FS_SM, length=2.5, width=0.6)
axes[0].set_ylabel("Latency (ms)", fontsize=FS, color=INK)
# The legend sits in the left panel's own headroom. Two placements were wrong before it:
# "upper left" with only 1.16x headroom put "No replication" under the tallest bar's "15.4"
# label, and a figure legend below the axes landed on the x tick labels. The left panel now
# carries 1.42x headroom, which the legend fills and no bar reaches.
axes[0].legend(handles=[Patch(facecolor=COL[i], label=runs[i]) for i in range(2)],
               fontsize=FS_SM, loc="upper left", frameon=False, borderpad=0.1,
               labelspacing=0.25, handlelength=1.1, handletextpad=0.45)
fig.tight_layout(pad=0.3, w_pad=0.6)
for ext in ("pdf", "svg", "png"):
    fig.savefig(os.path.splitext(out)[0] + "." + ext, dpi=360, bbox_inches="tight",
                pad_inches=0.012)
for run in runs:
    for key, title in SHOW:
        b, d, a = (max(vals[(run, p, key)]) for p in PHASES)
        print("%-16s %-6s before %6.2f  during %6.2f (%+.0f%%)  after %6.2f"
              % (run, title, b, d, 100 * (d / b - 1), a))
print("\nwrote %s" % (os.path.splitext(out)[0] + ".{pdf,svg,png}"))
