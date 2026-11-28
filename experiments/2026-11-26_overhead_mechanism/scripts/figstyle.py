"""Shared style for this set: the same conventions as experiments/tools/scaleout."""
import os, glob
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

# 3 replicas is blue and no replication is orange, as in the published
# tput_compare figure (REPRODUCE_TPUT.md section 1: A = #0072B2, B = #D55E00).
C_3REP, C_NOREP, C_ALONE = "#0072B2", "#D55E00", "#56B4E9"
INK, MUTED, BAND, GRID = "#1a1a1a", "#555555", "#e9e9e9", "#eeeeee"


def setup(width):
    if os.environ.get("CMU_DIR"):
        import matplotlib.font_manager as fm
        for p in glob.glob(os.path.join(os.environ["CMU_DIR"], "*.ttf")):
            fm.fontManager.addfont(p)
        plt.rcParams["font.family"] = "CMU Serif"
        plt.rcParams["mathtext.fontset"] = "cm"
    plt.rcParams["pdf.fonttype"] = plt.rcParams["ps.fonttype"] = 42
    compact = width < 4.0
    return (7.5 if compact else 9), (6.0 if compact else 7.5), compact


def tidy(ax, fs_sm):
    ax.grid(axis="y", color=GRID, lw=0.5, zorder=0)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    for sp in ("left", "bottom"):
        ax.spines[sp].set_linewidth(0.6)
    ax.tick_params(labelsize=fs_sm, length=2.5, width=0.6)


def save(fig, out):
    for ext in ("pdf", "svg", "png"):
        fig.savefig(os.path.splitext(out)[0] + "." + ext, dpi=360,
                    bbox_inches="tight", pad_inches=0.012)
    print("wrote %s" % (os.path.splitext(out)[0] + ".{pdf,svg,png}"))


def load(path="csv/runs.csv"):
    import csv
    d = {}
    for r in csv.DictReader(open(path)):
        for k, v in list(r.items()):
            if k not in ("arm", "topology", "mix", "qr"):
                r[k] = float(v)
        d[r["arm"]] = r
    return d
