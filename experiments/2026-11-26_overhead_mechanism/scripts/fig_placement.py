#!/usr/bin/env python3
"""The placement arm: moving the followers off the client-facing hosts changes nothing.

usage: fig_placement.py <outfile> [width_in]

topology_leaderalone.yml keeps three replicas per group and keeps quorum reads, but moves
the six donor followers off redis0/1/2, so each client-facing host runs ONE redis instance
instead of three (see fig_cpu: the follower bars go to zero and the machine drops to 6.8%
busy). If co-resident followers were stealing capacity from the leaders, throughput would
rise toward the no-replication line. It does not move.
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import figstyle as S
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.lines import Line2D

out = sys.argv[1]
W = float(sys.argv[2]) if len(sys.argv) > 2 else 3.33
FS, FS_SM, COMPACT = S.setup(W)
d = S.load()
GROUPS = [("50/50 read/update", "R3q50", "L50", "NRq50"),
          ("95/5 read/update", "R3q95", "L95", "NRq95")]

fig, ax = plt.subplots(figsize=(W, 1.7 if COMPACT else 2.05))
BW = 0.28
top = max(d[g[3]]["before"] for g in GROUPS)
for i, (mix, r3, la, nr) in enumerate(GROUPS):
    v3, vl, vn = d[r3]["before"], d[la]["before"], d[nr]["before"]
    ax.bar(i - BW / 2 - 0.012, v3, BW, color=S.C_3REP, zorder=3, lw=0)
    ax.bar(i + BW / 2 + 0.012, vl, BW, color=S.C_ALONE, zorder=3, lw=0)
    for x, v in ((i - BW / 2 - 0.012, v3), (i + BW / 2 + 0.012, vl)):
        ax.text(x, v - top * 0.022, "%.1f" % v, ha="center", va="top",
                fontsize=FS_SM - 0.5, color="white", zorder=4)
    # where the co-residency hypothesis said the leader-alone bar would land
    ax.plot([i - BW, i + BW], [vn, vn], color=S.C_NOREP, lw=0.9, ls=(0, (3, 2)), zorder=5)
    ax.text(i, top * 1.20, "%+.1f%%" % (100 * (vl / v3 - 1)), ha="center", va="bottom",
            fontsize=FS_SM, color=S.INK, zorder=4)
ax.set_xticks(range(len(GROUPS)))
ax.set_xticklabels([g[0] for g in GROUPS], fontsize=FS_SM)
ax.set_xlim(-0.58, len(GROUPS) - 0.42)
ax.set_ylim(0, top * 1.38)
ax.set_ylabel("YCSB before the\nmigration (kops/s)", fontsize=FS, color=S.INK, linespacing=1.15)
S.tidy(ax, FS_SM)
ax.legend(handles=[Patch(facecolor=S.C_3REP, label="3 replicas, followers co-resident"),
                   Patch(facecolor=S.C_ALONE, label="3 replicas, leaders alone"),
                   Line2D([], [], color=S.C_NOREP, lw=0.9, ls=(0, (3, 2)),
                          label="no replication")],
          fontsize=FS_SM - 1, loc="upper left", bbox_to_anchor=(-0.02, 0.86), frameon=False,
          handlelength=1.2, borderpad=0.1, labelspacing=0.18, handletextpad=0.45)
fig.tight_layout(pad=0.3)
S.save(fig, out)
for mix, r3, la, nr in GROUPS:
    print("  %-18s 3rep %6.1f  leaders-alone %6.1f  (%+.2f%%)   no replication %6.1f"
          % (mix, d[r3]["before"], d[la]["before"],
             100 * (d[la]["before"] / d[r3]["before"] - 1), d[nr]["before"]))
