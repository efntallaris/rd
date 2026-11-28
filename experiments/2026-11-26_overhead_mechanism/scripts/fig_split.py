#!/usr/bin/env python3
"""The published overhead, split into the cost on the read path and on the write path.

usage: fig_split.py <outfile> [width_in]

total      = no replication - 3 replicas, both with quorum reads (what the paper reports)
write path = the same difference measured with LOCAL reads, i.e. replication alone
read path  = the EXTRA cost of resolving a quorum read across three nodes rather than one,
             (3rep quorum->local) - (norepl quorum->local)
The two components sum to the total by construction; the figure's point is that the two
TOTALS are nearly equal (19.3 and 19.5 kops/s) while the split is completely different.

The grey band is the run-to-run spread MEASURED on repeats of one configuration: the two
50/50 no-replication runs differ by 4.5 kops/s (174.2 pre-hdr, 178.7 hdr) and the two
50/50 3-replica runs by 1.0 (158.4, 159.4). A bar inside the band is not a measurement.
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
NOISE = 4.5
C_TOT, C_WR, C_RD = "#444444", "#009E73", "#CC79A7"

rows = []
for mx, name in (("50", "50/50"), ("95", "95/5")):
    tot = d["NRq" + mx]["before"] - d["R3q" + mx]["before"]
    wr = d["N" + mx]["before"] - d["Q" + mx]["before"]
    qr_n = d["N" + mx]["before"] - d["NRq" + mx]["before"]
    qr_3 = d["Q" + mx]["before"] - d["R3q" + mx]["before"]
    rows.append((name, tot, wr, qr_3 - qr_n))

fig, ax = plt.subplots(figsize=(W, 1.75 if COMPACT else 2.1))
BW = 0.24
ax.axhspan(-NOISE, NOISE, color=S.BAND, zorder=1, lw=0)
for i, (name, tot, wr, rd) in enumerate(rows):
    for j, (v, c) in enumerate(((tot, C_TOT), (wr, C_WR), (rd, C_RD))):
        x = i + (j - 1) * BW
        ax.bar(x, v, BW * 0.9, color=c, zorder=3, lw=0)
        ax.text(x, v + (0.8 if v >= 0 else -0.8), "%.1f" % v, ha="center",
                va="bottom" if v >= 0 else "top", fontsize=FS_SM - 0.5, color=S.INK, zorder=4)
ax.axhline(0, color=S.MUTED, lw=0.6, zorder=2)
ax.set_xticks(range(len(rows)))
ax.set_xticklabels(["%s read/update" % r[0] for r in rows], fontsize=FS_SM)
ax.set_xlim(-0.55, len(rows) - 0.45)
ax.set_ylim(-5.5, 27.5)
ax.set_ylabel("Throughput lost to\nreplication (kops/s)", fontsize=FS, color=S.INK, linespacing=1.15)
S.tidy(ax, FS_SM)
ax.text(0.5, 2.4, "run-to-run\nspread", ha="center", va="center",
        fontsize=FS_SM - 1, color=S.MUTED, linespacing=1.05, zorder=4)
ax.legend(handles=[Patch(facecolor=C_TOT, label="total (as published)"),
                   Patch(facecolor=C_WR, label="write path"),
                   Patch(facecolor=C_RD, label="read path")],
          fontsize=FS_SM, loc="upper left", bbox_to_anchor=(-0.02, 1.03), frameon=False,
          handlelength=1.1, borderpad=0.1, labelspacing=0.2, handletextpad=0.45)
fig.tight_layout(pad=0.3)
S.save(fig, out)
for name, tot, wr, rd in rows:
    print("  %-6s total %5.1f   write path %5.1f   read path %5.1f   sum %5.1f"
          % (name, tot, wr, rd, wr + rd))
