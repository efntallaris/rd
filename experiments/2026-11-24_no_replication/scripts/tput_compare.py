#!/usr/bin/env python3
"""Throughput and latency before / during / after the migration, two runs on one figure.

usage: tput_compare.py <outfile> <labelA> <runA/exp> <labelB> <runB/exp> [width_in]

Parses the SAME per-client YCSB status lines plot_scaleout_ycsb.py and ycsb_csv.py parse, so
the three cannot disagree. Each run's clock is shifted so t=0 is ITS OWN migration start (the
COLD-EXCLUDED left edge from migration_window.txt), which is the only way two runs that began
at different wall-clock instants can share an axis.

Prints the before / during / after means it plots.
"""
import sys, os, re, glob, datetime

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

out = sys.argv[1]
runs = [(sys.argv[2], sys.argv[3]), (sys.argv[4], sys.argv[5])]
WIDTH = float(sys.argv[6]) if len(sys.argv) > 6 else 3.33
COMPACT = WIDTH < 4.0

FMT = "%Y-%m-%d %H:%M:%S"
pat = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d):\d+ \d+ sec: \d+ operations; ([\d.]+) current ops/sec')
lat_pat = {op: re.compile(r'\[%s AverageLatency\(us\)=([\d.]+)\]' % op) for op in ("READ", "UPDATE")}


def window(run):
    """(h, m, s, ms) of the COLD-EXCLUDED migration start, and its length."""
    s = open(os.path.join(run, "migration_window.txt"), errors="ignore").read()
    m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d):(\d\d):(\d\d)\.(\d+) ->", s)
    d = re.search(r"COLD-EXCLUDED[^\n]*?:\s+([\d.]+)s", s)
    return tuple(int(x) for x in m.groups()), float(d.group(1))


def series(run):
    """{t_rel: kops/s} summed over clients, and {t_rel: mean ms} weighted by throughput."""
    hms, dur = window(run)
    per = []
    for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*"))):
        if "load" in os.path.basename(f):
            continue
        d, lat = {}, {}
        for l in open(f, errors="ignore"):
            m = pat.match(l)
            if not m:
                continue
            t = datetime.datetime.strptime(m.group(1), FMT)
            d[t] = float(m.group(2))
            vals = [float(p.search(l).group(1)) / 1000.0 for p in lat_pat.values() if p.search(l)]
            if vals:
                lat[t] = sum(vals) / len(vals)
        if d:
            per.append((d, lat))
    if not per:
        raise SystemExit("no YCSB output under %s" % run)
    # t=0 at the migration start. The YCSB stamps are UTC and the redis logs are local, so
    # anchor on the day of the first YCSB sample and take the nearest such wall-clock instant.
    anyt = min(min(d) for d, _ in per)
    h, mi, se, ms = hms
    tz = round((datetime.datetime.utcnow() - datetime.datetime.now()).total_seconds() / 3600)
    t0 = anyt.replace(hour=h, minute=mi, second=se, microsecond=0) + datetime.timedelta(hours=tz,
                                                                                        milliseconds=ms)
    while t0 < anyt - datetime.timedelta(hours=12):
        t0 += datetime.timedelta(days=1)
    while t0 > anyt + datetime.timedelta(hours=12):
        t0 -= datetime.timedelta(days=1)
    tp, la = {}, {}
    for d, lat in per:
        for t, v in d.items():
            tp[round((t - t0).total_seconds())] = tp.get(round((t - t0).total_seconds()), 0.0) + v
        for t, v in lat.items():
            k = round((t - t0).total_seconds())
            la.setdefault(k, []).append((v, d.get(t, 0.0)))
    la = {k: (sum(a * w for a, w in v) / sum(w for _, w in v)) if sum(w for _, w in v) else None
          for k, v in la.items()}
    return {k: v / 1e3 for k, v in tp.items()}, la, dur


def band(s, a, b):
    v = [x for t, x in s.items() if a <= t < b and x == x]
    return (sum(v) / len(v)) if v else float("nan")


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
INK, MUTED, BAND = "#1a1a1a", "#555555", "#e9e9e9"

data = [(lab,) + series(run) for lab, run in runs]
DUR = max(d for _, _, _, d in data)

fig, (ax, lax) = plt.subplots(2, 1, figsize=(WIDTH, 1.55 if COMPACT else 1.9), sharex=True,
                              gridspec_kw={"height_ratios": [1.35, 1.0], "hspace": 0.16})
X0, X1 = -9.5, 30.5
# BANDS. "during" is deliberately NOT a mean: through the migration the throughput ramps
# from the 3-group level to the 6-group level, so a mean over that window measures where the
# ramp happened to be sampled, and the two runs do not even hold the same number of samples
# in it (8 against 7, their windows differing by 0.07 s). The comparable numbers are the two
# flat stretches either side and the depth of the dip at the start.
print("%-18s %9s %9s %9s %9s %8s" % ("", "before", "dip", "after", "dip %", "mig s"))
stats = []
for i, (lab, tp, la, dur) in enumerate(data):
    xs = sorted(t for t in tp if X0 <= t <= X1)
    ax.plot(xs, [tp[t] for t in xs], color=COL[i], lw=1.2, zorder=3, label=lab)
    lx = sorted(t for t in la if X0 <= t <= X1 and la[t] is not None)
    lax.plot(lx, [la[t] for t in lx], color=COL[i], lw=1.2, zorder=3)
    b = band(tp, -10, 0)
    dip = min([v for t, v in tp.items() if 0 <= t <= dur + 1] or [float("nan")])
    a = band(tp, dur + 5, dur + 20)
    print("%-18s %9.1f %9.1f %9.1f %8.1f%% %8.2f" % (lab, b, dip, a, 100 * (dip / b - 1), dur))
    stats.append((lab, b, dip, a))
    bl = band(la, -10, 0)
    pk = max([v for t, v in la.items() if v is not None and 0 <= t <= dur + 1] or [float("nan")])
    al = band(la, dur + 5, dur + 20)
    print("%-18s %9.2f %9.2f %9.2f %8s %8s   latency ms (peak, not dip)" % ("", bl, pk, al, "", ""))
if len(stats) == 2:
    (_, b0, d0, a0_), (_, b1, d1, a1_) = stats
    print("\n  before  %+.1f%%   after  %+.1f%%   (second run against the first)"
          % (100 * (b1 / b0 - 1), 100 * (a1_ / a0_ - 1)))

# The migration window. The two runs differ by 0.07 s here, which at this scale is a third of
# a line width: drawing each run's own end gave two "different" rules a pixel apart, which
# reads as noise rather than as a measurement. Shade the longer window alone unless they
# genuinely differ, and let the caption carry the 0.07 s.
SHORT = min(d for _, _, _, d in data)
for a_ in (ax, lax):
    a_.axvspan(0, DUR, color=BAND, zorder=0, lw=0)
if DUR - SHORT >= 0.25:
    for i, (lab, tp, la, dur) in enumerate(data):
        for a_ in (ax, lax):
            a_.axvline(dur, color=COL[i], lw=0.8, ls=(0, (3, 2)), zorder=2, alpha=0.9)
for a_ in (ax, lax):
    a_.axvline(0, color=MUTED, lw=0.8, ls=(0, (3, 2)), zorder=2)
    a_.set_xlim(X0, X1)
    a_.grid(axis="y", color="#eeeeee", lw=0.5, zorder=0)
    for sp in ("top", "right"):
        a_.spines[sp].set_visible(False)
    a_.tick_params(labelsize=FS_SM, length=2.5, width=0.6)
    for sp in ("left", "bottom"):
        a_.spines[sp].set_linewidth(0.6)
# Ticks every 100 kops/s: matplotlib's default put one at 0 and one at 200 and nothing else,
# so the after/before gap could not be read off the axis.
_top = max(v for _, tp, _, _ in data for t, v in tp.items() if X0 <= t <= X1)
ax.set_ylim(0, _top * 1.14)
ax.set_yticks([y for y in range(0, int(_top * 1.14) + 1, 100)])
ax.set_ylabel("YCSB\n(kops/s)", fontsize=FS, color=INK, linespacing=1.15)
lax.set_ylabel("Mean\nlatency (ms)", fontsize=FS, color=INK, linespacing=1.15)
lax.set_xlabel("Time from the migration start (s)", fontsize=FS, color=INK)
ax.tick_params(labelbottom=False)
h = [Line2D([], [], color=COL[i], lw=1.2, label=data[i][0]) for i in range(len(data))]
h.append(Patch(facecolor=BAND, label="Migration"))
ax.legend(handles=h, fontsize=FS_SM, loc="lower right", frameon=False, handlelength=1.5,
          borderpad=0.15, labelspacing=0.22, handletextpad=0.5)
fig.align_ylabels([ax, lax])
fig.tight_layout(pad=0.3, h_pad=0.4)
for ext in ("pdf", "svg", "png"):
    fig.savefig(os.path.splitext(out)[0] + "." + ext, dpi=360,
                bbox_inches="tight", pad_inches=0.012)
print("\nwrote %s" % (os.path.splitext(out)[0] + ".{pdf,svg,png}"))
