#!/usr/bin/env python3
"""Throughput with quorum reads and with local reads, both mixes.

usage: fig_matrix.py <outfile> [width_in]

The whole 2x2: {3 replicas, no replication} x {quorum reads, local reads}, one panel per
workload mix, shared y so the two mixes are directly comparable. The number over each pair
is the 3-replica deficit against its OWN no-replication partner.
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import figstyle as S
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

out = sys.argv[1]
W = float(sys.argv[2]) if len(sys.argv) > 2 else 3.33
FS, FS_SM, COMPACT = S.setup(W)
d = S.load()

PANELS = [("50/50 read/update", "50"), ("95/5 read/update", "95")]
fig, axes = plt.subplots(1, 2, figsize=(W, 1.75 if COMPACT else 2.1), sharey=True,
                         gridspec_kw={"wspace": 0.10})
top = max(d[a]["before"] for a in d)
BW = 0.34
for ax, (title, mx) in zip(axes, PANELS):
    cells = [("quorum\nreads", "NRq" + mx, "R3q" + mx), ("local\nreads", "N" + mx, "Q" + mx)]
    for i, (lab, nr, r3) in enumerate(cells):
        vn, v3 = d[nr]["before"], d[r3]["before"]
        ax.bar(i - BW / 2, vn, BW, color=S.C_NOREP, zorder=3, lw=0)
        ax.bar(i + BW / 2, v3, BW, color=S.C_3REP, zorder=3, lw=0)
        for x, v in ((i - BW / 2, vn), (i + BW / 2, v3)):
            ax.text(x, v + top * 0.015, "%.0f" % v, ha="center", va="bottom",
                    fontsize=FS_SM - 0.5, color=S.INK, zorder=4)
        # the deficit, over the pair, in the headroom reserved below
        ax.text(i, top * 1.17, "%+.1f%%" % (100 * (v3 / vn - 1)), ha="center", va="bottom",
                fontsize=FS_SM, color=S.INK, zorder=4)
    ax.set_xticks(range(len(cells)))
    ax.set_xticklabels([c[0] for c in cells], fontsize=FS_SM, linespacing=1.05)
    ax.set_xlim(-0.62, len(cells) - 0.38)
    ax.set_title(title, fontsize=FS, color=S.INK, pad=2.5)
    S.tidy(ax, FS_SM)
# 1.30: headroom for the per-pair deficit label at 1.17 plus its own height. Without it the
# "+0.4%" over the local-reads pair sat on the top spine.
axes[0].set_ylim(0, top * 1.30)
axes[0].set_ylabel("YCSB before the\nmigration (kops/s)", fontsize=FS, color=S.INK, linespacing=1.15)
axes[0].legend(handles=[Patch(facecolor=S.C_NOREP, label="no replication"),
                        Patch(facecolor=S.C_3REP, label="3 replicas")],
               fontsize=FS_SM, loc="upper left", bbox_to_anchor=(-0.02, 0.84),
               frameon=False, handlelength=1.1, borderpad=0.1, labelspacing=0.2,
               handletextpad=0.45)
fig.tight_layout(pad=0.3, w_pad=0.5)
S.save(fig, out)
for mx, nm in (("50", "50/50"), ("95", "95/5")):
    print("  %-6s quorum %6.1f / %6.1f = %+.1f%%   local %6.1f / %6.1f = %+.1f%%" % (
        nm, d["R3q" + mx]["before"], d["NRq" + mx]["before"],
        100 * (d["R3q" + mx]["before"] / d["NRq" + mx]["before"] - 1),
        d["Q" + mx]["before"], d["N" + mx]["before"],
        100 * (d["Q" + mx]["before"] / d["N" + mx]["before"] - 1)))
