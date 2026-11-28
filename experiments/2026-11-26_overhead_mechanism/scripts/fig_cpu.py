#!/usr/bin/env python3
"""Where the CPU goes on a client-facing host, before the migration.

usage: fig_cpu.py <outfile> [width_in]

Mean over redis0/1/2 -- the three hosts that carry all client traffic before the
migration; redis3-redis9 sit at 0.2% busy and 0.0 MB/s until it starts. From the pidstat
the harness already records in every run (tasks/monitor/start_monitoring.yml).

The leader is ONE SATURATED THREAD at 100% of a core in every configuration, and the hosts
have 20 cores. So the followers' share is not taken from the leader: there are nineteen
idle cores beside it. Horizontal bars because six configuration names do not fit under six
vertical bars at column width.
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
C_LEAD, C_FOLL = "#0072B2", "#9ecae9"

ROWS = [("95/5", "no replication", "NRq95"), ("95/5", "3 replicas", "R3q95"),
        ("95/5", "leaders alone", "L95"), (None, None, None),
        ("50/50", "no replication", "NRq50"), ("50/50", "3 replicas", "R3q50"),
        ("50/50", "leaders alone", "L50")]

fig, ax = plt.subplots(figsize=(W, 1.85 if COMPACT else 2.2))
ys, labs = [], []
for i, (mix, name, arm) in enumerate(ROWS):
    y = len(ROWS) - 1 - i
    if arm is None:
        ys.append(y); labs.append("")
        continue
    L, F = d[arm]["leader_cpu"], d[arm]["follower_cpu"]
    ax.barh(y, L, 0.62, color=C_LEAD, zorder=3, lw=0)
    ax.barh(y, F, 0.62, left=L, color=C_FOLL, zorder=3, lw=0)
    ax.text(L + F + 4, y, "%.0f%%" % (L + F), ha="left", va="center",
            fontsize=FS_SM - 1, color=S.INK, zorder=4)
    ys.append(y); labs.append(name)
ax.axvline(100, color=S.MUTED, lw=0.7, ls=(0, (3, 2)), zorder=4)
ax.set_yticks(ys)
ax.set_yticklabels(labs, fontsize=FS_SM - 0.5)
ax.set_ylim(-0.6, len(ROWS) - 0.4)
ax.set_xlim(0, 258)
ax.set_xticks([0, 50, 100, 150, 200])
ax.set_xlabel("CPU on a client-facing host (% of one core)", fontsize=FS, color=S.INK)
ax.grid(axis="x", color=S.GRID, lw=0.5, zorder=0)
for sp in ("top", "right"):
    ax.spines[sp].set_visible(False)
for sp in ("left", "bottom"):
    ax.spines[sp].set_linewidth(0.6)
ax.tick_params(labelsize=FS_SM, length=2.5, width=0.6)
# the mix labels, in the blank row and above the top row
for y, mix in ((len(ROWS) - 1 + 0.72, "95/5 read/update"), (2 + 0.72, "50/50 read/update")):
    ax.text(5, y, mix, ha="left", va="center", fontsize=FS_SM, color=S.INK, zorder=4)
ax.text(252, 0.45, "20 cores per host:\nthe whole machine\nis 7-12% busy", ha="right",
        va="center", fontsize=FS_SM - 1.5, color=S.MUTED, linespacing=1.25, zorder=4)
ax.legend(handles=[Patch(facecolor=C_LEAD, label="leader"),
                   Patch(facecolor=C_FOLL, label="followers"),
                   Line2D([], [], color=S.MUTED, lw=0.7, ls=(0, (3, 2)),
                          label="one thread saturated")],
          fontsize=FS_SM - 1, loc="lower right", bbox_to_anchor=(1.02, 0.60), frameon=False,
          handlelength=1.0, borderpad=0.1, labelspacing=0.18, handletextpad=0.4)
fig.tight_layout(pad=0.3)
S.save(fig, out)
for mix, name, arm in ROWS:
    if arm:
        print("  %-6s %-15s leader %5.1f%%  followers %5.1f%%  machine %4.1f%%  nic %5.1f/%5.1f MB/s"
              % (mix, name, d[arm]["leader_cpu"], d[arm]["follower_cpu"],
                 d[arm]["machine_busy"], d[arm]["nic_in_mb"], d[arm]["nic_out_mb"]))
