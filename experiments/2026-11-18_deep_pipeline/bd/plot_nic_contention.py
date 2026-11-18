#!/usr/bin/env python3
"""redis0's outbound NIC during the 5-replica deep run: it is BOTH sg1's donor and
sg4's F3, so a migration copy and a chain relay leave the same interface at the same
time, in the same direction. Times read from the donor's transfer_ms and the
CHAIN recipe "wired link" lines of D5_r1."""
import os, glob, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

plt.rcParams.update({"font.family": ["Times New Roman", "Times", "STIXGeneral"],
                     "axes.linewidth": .8, "savefig.bbox": "tight", "savefig.pad_inches": .02})
if os.environ.get("CMU_DIR"):
    import matplotlib.font_manager as fm
    for f in glob.glob(os.environ["CMU_DIR"] + "/*.ttf"): fm.fontManager.addfont(f)
    plt.rcParams.update({"font.family": ["CMU Serif"]})
FS = 14
T0 = 6.438
COPY  = [(6.438, 6.944), (6.975, 7.477), (7.665, 8.179), (8.206, 9.184)]   # sg1 donor -> redis3
RELAY = [(8.161, 9.174), (9.228, 9.753), (9.754, 10.278), (10.440, 10.964)] # sg4 F3 -> redis1
DARK, MID = "#1d1f21", "#6c7175"

fig, ax = plt.subplots(figsize=(12, 3.5))
for y, spans, col, lab in ((1, COPY, DARK, "sg1 donor → redis3   (migration copy)"),
                           (0, RELAY, MID, "sg4 F3 → redis1   (chain relay)")):
    for a, b in spans:
        ax.barh(y, b - a, left=a - T0, height=.5, color=col, zorder=3)
        ax.text((a + b) / 2 - T0, y, "%d ms" % round((b - a) * 1000), ha="center", va="center",
                color="white", fontsize=FS - 2, zorder=4)
    ax.text(-0.12, y, lab, ha="right", va="center", fontsize=FS)

a, b = max(COPY[3][0], RELAY[0][0]), min(COPY[3][1], RELAY[0][1])
ax.axvspan(a - T0, b - T0, color=DARK, alpha=.12, lw=0, zorder=1)
ax.annotate("", xy=(a - T0, 1.62), xytext=(b - T0, 1.62), annotation_clip=False,
            arrowprops=dict(arrowstyle="<|-|>", color=DARK, lw=1.3, shrinkA=0, shrinkB=0, mutation_scale=11))
ax.text((a + b) / 2 - T0, 1.70, "both outbound on redis0 at once, %d ms" % round((b - a) * 1000),
        ha="center", va="bottom", fontsize=FS - 1, color=DARK)
ax.text((COPY[3][0] + COPY[3][1]) / 2 - T0, -0.62,
        "copy 978 ms and relay 1013 ms — each about 2× the ~505 / ~524 ms they take alone",
        ha="center", va="top", fontsize=FS - 1, color=DARK)

ax.set_yticks([]); ax.set_ylim(-.95, 1.95)
ax.set_xlim(-.25, 4.8); ax.set_xlabel("Time from the first copy (s)", fontsize=FS)
ax.tick_params(labelsize=FS - 2)
ax.set_title("redis0 is both a donor and a chain follower: two outbound flows, one NIC, one direction",
             fontsize=FS + 1, pad=10)
for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
ax.grid(True, axis="x", color="#c9cdd0", ls=":", lw=.7); ax.set_axisbelow(True)
for ext in ("png", "pdf"):
    fig.savefig("bd/nic_contention." + ext, dpi=300)
print("wrote bd/nic_contention.{png,pdf}")
