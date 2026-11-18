#!/usr/bin/env python3
"""sg4's replica chain, drawn as a ring so the chain is consecutive hops.

At 3 replicas the chain stops at redis5. At 5 it carries on to redis0 and redis1 --
already the DONOR hosts for sg1 and sg2 -- so redis0 has two outbound flows at once:
its migration copy to redis3 (the chord) and its chain relay to redis1 (the arc).
Timings from D5_r1: donor transfer_ms and the CHAIN recipe "wired link" lines."""
import os, glob, math, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

plt.rcParams.update({"font.family": ["Times New Roman", "Times", "STIXGeneral"],
                     "savefig.bbox": "tight", "savefig.pad_inches": .03})
if os.environ.get("CMU_DIR"):
    import matplotlib.font_manager as fm
    for f in glob.glob(os.environ["CMU_DIR"] + "/*.ttf"): fm.fontManager.addfont(f)
    plt.rcParams.update({"font.family": ["CMU Serif"]})
FS, R = 13, 1.65
HOT, COOL, GREY = "#1d1f21", "#8a9097", "#b9bdc0"
# ring order = chain order, so every hop is a neighbouring arc
ANG = {"redis3": 180, "redis4": 240, "redis5": 300, "redis0": 0, "redis1": 60, "redis2": 120}
P = {k: (R * math.cos(math.radians(a)), R * math.sin(math.radians(a))) for k, a in ANG.items()}

def node(ax, n, role, hot=False):
    x, y = P[n]
    ax.add_patch(FancyBboxPatch((x - .48, y - .19), .96, .38, boxstyle="round,pad=0.02",
                                fc="#dfe1e3" if hot else "#f4f5f6", ec=HOT if hot else GREY,
                                lw=2.2 if hot else 1.0, zorder=4))
    ax.text(x, y + .055, n, ha="center", va="center", fontsize=FS, zorder=5,
            fontweight="bold" if hot else "normal")
    ax.text(x, y - .10, role, ha="center", va="center", fontsize=FS - 4, color="#5d666d", zorder=5)

def link(ax, a, b, col, lw, rad, label=None, lab=None):
    ax.add_patch(FancyArrowPatch(P[a], P[b], connectionstyle="arc3,rad=%g" % rad,
                                 arrowstyle="-|>", mutation_scale=17, color=col, lw=lw,
                                 shrinkA=32, shrinkB=32, zorder=2))
    if label:
        ax.text(lab[0], lab[1], label, ha="center", va="center", fontsize=FS - 3,
                color=col, zorder=6)

fig, axes = plt.subplots(1, 2, figsize=(14.5, 6.4))
for ax, n in zip(axes, (3, 5)):
    hot = n == 5
    node(ax, "redis3", "sg4 leader"); node(ax, "redis4", "sg4 F1"); node(ax, "redis5", "sg4 F2")
    node(ax, "redis0", "sg1 donor" + ("  +  sg4 F3" if hot else ""), hot=hot)
    node(ax, "redis1", "sg2 donor" + ("  +  sg4 F4" if hot else ""), hot=hot)
    node(ax, "redis2", "sg3 donor")
    link(ax, "redis3", "redis4", COOL, 1.8, -.22, "chain", (-1.42, -1.42))
    link(ax, "redis4", "redis5", COOL, 1.8, -.22, "chain", (0, -2.00))
    link(ax, "redis0", "redis3", HOT, 2.6, 0, "migration copy", (0, .17))
    if hot:
        link(ax, "redis5", "redis0", COOL, 1.8, -.22, "relay F2→F3", (1.50, -1.42))
        link(ax, "redis0", "redis1", HOT, 2.6, -.22, "relay F3→F4", (2.08, .80))
        ax.text(0, -2.55, "redis0 sends BOTH at once — one NIC, one direction\n"
                          "copy 978 ms + relay 1013 ms  (alone: ~505 / ~524 ms)",
                ha="center", va="top", fontsize=FS - 1, color=HOT)
    else:
        ax.text(0, -2.55, "redis0 sends only its migration copy\n~505 ms",
                ha="center", va="top", fontsize=FS - 1, color="#5d666d")
    ax.set_title("%d replicas" % n, fontsize=FS + 3, pad=4, fontweight="bold")
    ax.set_xlim(-2.6, 2.6); ax.set_ylim(-3.25, 2.3); ax.set_aspect("equal"); ax.axis("off")
for ext in ("png", "pdf"): fig.savefig("bd/topology_links." + ext, dpi=300)
print("wrote bd/topology_links.{png,pdf}")
