#!/usr/bin/env python3
"""Paper figures for the 3-vs-5 replica scale-out comparison, rebuilt from raw run data.

usage: paper_3vs5.py --out DIR [--width IN] [--only NAME,...] LABEL=RUNDIR [LABEL=RUNDIR ...]

  RUNDIR   a run directory holding, as run.sh collects them:
             exp/ycsb/<host>/tmp/ycsb_output_<host>     YCSB status lines + [OVERALL]
             exp/logs/<host>/**/<host>_mpstat.txt       per-host CPU, 1 Hz
             exp/migration_window.txt                   migration_window.py output
  LABEL    repeat a label to pool reps; the mean is drawn and the min-max range annotated.
  --width  figure width in inches. 3.33 (default) = one column of a two-column paper.
  --only   subset of: window,timeseries,phase,cpu,wholerun

Everything on paper is sized in points at the final width, so do not rescale the output.
Grayscale throughout: three replicas dark and solid, five replicas lighter and dashed;
read and write use interlocking dash patterns so neither line can hide the other where
they overlap (they run within 0.1 ms of each other).

Two traps this encodes, both of which produced wrong numbers by hand:
  * YCSB prints every status sample TWICE. Summing the log without dedup doubles throughput.
  * YCSB timestamps are UTC; mpstat and the migration window are host-local. The offset is
    derived per run from the two start times rather than hardcoded.
"""
import argparse, glob, os, re, sys
from datetime import datetime, timedelta

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

# ---- house style ---------------------------------------------------------------------------
THREE, FIVE, GRID, INK = "#16191c", "#565d64", "#a3a9ae", "#15191c"
MUTED = "#5d666d"          # legend swatches for read/write: neutral, but not as pale as the grid
FS = 7.5                                   # label size on paper, points
DASH_READ, DASH_WRITE = (0, (5, 3)), (3, (3, 5))      # interlocking: write sits in read's gaps
plt.rcParams.update({
    "font.family": "monospace", "font.size": FS,
    "axes.labelsize": FS, "xtick.labelsize": FS, "ytick.labelsize": FS,
    "legend.fontsize": FS, "axes.linewidth": 0.6,
    "xtick.major.width": 0.6, "ytick.major.width": 0.6,
    "xtick.major.size": 2.5, "ytick.major.size": 2.5,
    "savefig.bbox": "tight", "savefig.pad_inches": 0.015,
})
def style(label):
    """(colour, linestyle, marker-fill) for a topology label."""
    five = "5" in label
    return (FIVE if five else THREE), ((0, (3.6, 1.9)) if five else "solid"), ("none" if five else "full")

# ---- parsing -------------------------------------------------------------------------------
YCSB_RX = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d):(\d{3}) \d+ sec: (\d+) operations; ([\d.]+) current")
def _lat(line, op):
    m = re.search(r"\[%s AverageLatency\(us\)=([\d.]+)\]" % op, line)
    return float(m.group(1)) if m else None

def parse_ycsb(path):
    """[(epoch, cumulative_ops, read_us, write_us)], duplicates and the CLEANUP sample removed."""
    rows, seen = [], set()
    for line in open(path, errors="replace"):
        m = YCSB_RX.match(line.strip())
        if not m or "CLEANUP" in line:
            continue
        key = (m.group(3), m.group(4))
        if key in seen:                     # YCSB prints each sample twice
            continue
        seen.add(key)
        t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").timestamp() + int(m.group(2)) / 1000
        rows.append((t, int(m.group(3)), _lat(line, "READ"), _lat(line, "UPDATE")))
    rows.sort()
    return rows

def parse_overall(path):
    out = {}
    for line in open(path, errors="replace"):
        m = re.match(r"^\[(\w+)\], (Throughput\(ops/sec\)|AverageLatency\(us\)|Operations), ([\d.]+)", line)
        if m:
            out[(m.group(1), m.group(2))] = float(m.group(3))
    return out

MPSTAT_RX = re.compile(r"^(\d\d:\d\d:\d\d [AP]M)\s+all\s+(.*)$")
HEAD_RX = re.compile(r"_x86_64_.*\(\d+ CPU\)|^Linux ")
DATE_RX = re.compile(r"(\d\d/\d\d/\d{4})")
def parse_mpstat(path):
    """[(naive epoch in HOST-LOCAL clock, %busy)].

    These files are APPENDED to, run after run: one seen here had 34 date headers spanning
    three days. Carry the date forward from the most recent header -- taking only the first
    one stamps every sample with the wrong day, and ignoring dates altogether silently
    averages unrelated runs that happen to share a time of day. Both of those produced
    wrong client-CPU numbers before this was noticed.
    """
    day, prev, rows = None, None, []
    for line in open(path, errors="replace"):
        d = DATE_RX.search(line)
        if d and HEAD_RX.search(line):
            day, prev = datetime.strptime(d.group(1), "%m/%d/%Y"), None
            continue
        m = MPSTAT_RX.match(line)
        if not m or day is None:
            continue
        t = datetime.strptime(m.group(1), "%I:%M:%S %p")
        if prev is not None and (t.hour, t.minute, t.second) < prev:
            day += timedelta(days=1)                      # the segment crossed midnight
        prev = (t.hour, t.minute, t.second)
        rows.append((day.replace(hour=t.hour, minute=t.minute, second=t.second).timestamp(),
                     100.0 - float(m.group(2).split()[-1])))
    rows.sort()
    return rows

WIN_RX = re.compile(r"COLD-EXCLUDED.*?:\s*([\d.]+)s\s*\[(\d\d:\d\d:\d\d\.\d+) -> (\d\d:\d\d:\d\d\.\d+)\]")
def parse_window(path):
    m = WIN_RX.search(open(path, errors="replace").read())
    if not m:
        return None
    return float(m.group(1)), m.group(2), m.group(3)

def _hosts(rundir):
    out = {}
    for p in glob.glob(os.path.join(rundir, "exp/logs/*/**/*_mpstat.txt"), recursive=True):
        out[os.path.basename(p)[:-len("_mpstat.txt")]] = p
    return out

class Run:
    """One run: YCSB series on a common clock, the migration window, and per-host CPU."""
    def __init__(self, rundir):
        self.dir = rundir
        ys = sorted(glob.glob(os.path.join(rundir, "exp/ycsb/*/tmp/ycsb_output_*")))
        ys = [p for p in ys if "_load_" not in p]
        if not ys:
            raise SystemExit("no YCSB run output under %s" % rundir)
        self.clients = [parse_ycsb(p) for p in ys]
        self.overall = [parse_overall(p) for p in ys]
        self.t0 = min(c[0][0] for c in self.clients if c)
        self.tend = max(c[-1][0] for c in self.clients if c) - self.t0

        self.cpu, self.offset = {}, 0.0
        hosts = _hosts(rundir)
        raw = {h: parse_mpstat(p) for h, p in sorted(hosts.items())}
        raw = {h: v for h, v in raw.items() if v}
        if raw:
            # YCSB logs UTC, mpstat logs host-local, so they differ by a whole number of hours.
            # Do NOT derive that from the first sample: mpstat files accumulate across runs, so
            # the first sample can be days old. Pick the hour shift that lands the most samples
            # inside this run's window -- that is the shift that makes the data mean anything.
            pool = sorted(t for v in raw.values() for t, _ in v)
            lo, hi = self.t0, self.t0 + self.tend
            def inwin(k):
                d = k * 3600.0
                return sum(1 for t in pool if lo <= t + d <= hi)
            k = max(range(-72, 73), key=inwin)
            self.offset, n = k * 3600.0, inwin(k)
            if n < 30:
                print("  ! %s: only %d mpstat samples land in the run at the best hour shift "
                      "(%+d h) -- CPU numbers suspect" % (rundir, n, k), file=sys.stderr)
            for h, v in raw.items():
                self.cpu[h] = [(t + self.offset - self.t0, b) for t, b in v]

        self.win = None
        wp = os.path.join(rundir, "exp/migration_window.txt")
        if os.path.exists(wp):
            w = parse_window(wp)
            if w:
                dur, a, b = w
                base = datetime.fromtimestamp(self.t0 - self.offset)
                def rel(s, shift):
                    day = (base + timedelta(days=shift)).strftime("%Y-%m-%d")
                    t = datetime.strptime(day + " " + s, "%Y-%m-%d %H:%M:%S.%f").timestamp()
                    return t + self.offset - self.t0
                # the window is quoted as a time of day only; pick the day that puts it in the run
                shift = min((-1, 0, 1), key=lambda d: 0 if 0 <= rel(a, d) <= self.tend
                            else min(abs(rel(a, d)), abs(rel(a, d) - self.tend)))
                self.win = (dur, rel(a, shift), rel(b, shift))
                if not (0 <= self.win[1] < self.win[2] <= self.tend):
                    print("  ! %s: migration window %.1f-%.1f s falls outside the %.0f s run"
                          % (rundir, self.win[1], self.win[2], self.tend), file=sys.stderr)

    def series(self):
        """[(t, aggregate ops/s, read ms, write ms)] -- interval rates, summed over clients."""
        per = []
        for c in self.clients:
            per.append([((b[0] + a[0]) / 2 - self.t0, (b[1] - a[1]) / (b[0] - a[0]), b[2], b[3])
                        for a, b in zip(c, c[1:]) if b[0] > a[0]])
        n = min(len(p) for p in per)
        out = []
        for i in range(n):
            t = sum(p[i][0] for p in per) / len(per)
            tp = sum(p[i][1] for p in per)
            rd = [p[i][2] for p in per if p[i][2]]
            wr = [p[i][3] for p in per if p[i][3]]
            out.append((t, tp, (sum(rd) / len(rd) / 1000) if rd else None,
                        (sum(wr) / len(wr) / 1000) if wr else None))
        return out

    def phases(self, warmup=8.0):
        """{'before'|'during'|'after': (ops/s, read ms, write ms)} averaged over each phase."""
        if not self.win:
            return {}
        _, m0, m1 = self.win
        s, out = self.series(), {}
        for name, lo, hi in (("before", warmup, m0), ("during", m0, m1), ("after", m1, self.tend)):
            v = [x for x in s if lo <= x[0] < hi]
            if not v:
                continue
            rd = [x[2] for x in v if x[2]]
            wr = [x[3] for x in v if x[3]]
            out[name] = (sum(x[1] for x in v) / len(v),
                         sum(rd) / len(rd) if rd else float("nan"),
                         sum(wr) / len(wr) if wr else float("nan"))
        return out

    def cpu_phases(self, warmup=8.0):
        if not self.win:
            return {}
        _, m0, m1 = self.win
        out = {}
        for h, rows in self.cpu.items():
            d = {}
            for name, lo, hi in (("before", warmup, m0), ("during", m0, m1), ("after", m1, self.tend)):
                v = [b for t, b in rows if lo <= t < hi]
                if v:
                    d[name] = sum(v) / len(v)
            out[h] = d
        return out

def mean(xs):
    xs = [x for x in xs if x == x]
    return sum(xs) / len(xs) if xs else float("nan")

# ---- figures -------------------------------------------------------------------------------
def save(fig, out, name):
    # FIG_FORMATS lets a caller ask for svg as well (2026-11-19): an offline HTML artifact
    # needs inline SVG, and rasterising the pdf loses the text. Default is unchanged.
    for ext in os.environ.get("FIG_FORMATS", "pdf,png").split(","):
        p = os.path.join(out, "%s.%s" % (name, ext))
        fig.savefig(p, dpi=300)
    plt.close(fig)
    print("  wrote %s/%s.{%s}" % (out, name, os.environ.get("FIG_FORMATS", "pdf,png")))

def fig_window(groups, out, width):
    fig, ax = plt.subplots(figsize=(width, width * 0.42))
    labs = list(groups)
    ys = range(len(labs))
    for i, lab in enumerate(labs):
        ds = [r.win[0] for r in groups[lab] if r.win]
        if not ds:
            continue
        m = mean(ds)
        col, _, _ = style(lab)
        ax.barh(i, m, height=.55, color=col, alpha=.85,
                xerr=([m - min(ds)], [max(ds) - m]) if len(ds) > 1 else None,
                error_kw=dict(ecolor=INK, elinewidth=.7, capsize=2))
        ax.text(max(ds) + .28, i, "%.2f s" % m, va="center", fontsize=FS, fontweight="bold", color=INK)
    ax.set_yticks(list(ys)); ax.set_yticklabels([l.split()[0] for l in labs])
    ax.set_ylabel("replicas in sg4", labelpad=6); ax.set_xlabel("migration duration (s)")
    ax.invert_yaxis()
    ax.set_xlim(0, max(1.0, max(mean([r.win[0] for r in g if r.win]) for g in groups.values())) * 1.25)
    for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
    save(fig, out, "fig_migration_window")

def fig_timeseries(groups, out, width, tmax=50.0):
    fig, (a1, a2) = plt.subplots(2, 1, figsize=(width, width * 0.92), sharex=True,
                                 gridspec_kw=dict(hspace=.12))
    for lab, runs in groups.items():
        col, ls, fill = style(lab)
        s = runs[0].series()                       # the representative run carries the shape
        t = [x[0] for x in s if x[0] <= tmax]
        a1.plot(t, [x[1] / 1000 for x in s[:len(t)]], color=col, linestyle=ls, lw=.9, label=lab)
        for key, dash, mk in ((2, DASH_READ, "s"), (3, DASH_WRITE, "o")):
            y = [x[key] for x in s[:len(t)]]
            a2.plot(t, y, color=col, linestyle=dash, lw=.9, marker=mk, markevery=8,
                    ms=2.4, markerfacecolor=(col if fill == "full" else "white"),
                    markeredgecolor=col, markeredgewidth=.7)
        if runs[0].win:
            _, m0, m1 = runs[0].win
            for ax in (a1, a2):
                ax.axvspan(m0, m1, color=col, alpha=.12, lw=0)
    a1.set_ylabel("YCSB th/put\n(kops/s)"); a2.set_ylabel("Latency\n(ms)"); a2.set_xlabel("time (s)")
    a2.set_xlim(0, tmax)
    a1.set_ylim(0, None); a2.set_ylim(0, None)   # zero baselines: do not exaggerate the step
    for ax in (a1, a2):
        ax.grid(True, axis="y", color=GRID, ls=(0, (0.7, 2.6)), lw=.6)
        ax.set_axisbelow(True)
        for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
    h = [Line2D([], [], color=style(l)[0], linestyle=style(l)[1], lw=.9,
                marker="s", ms=2.4, markerfacecolor=(style(l)[0] if style(l)[2] == "full" else "white"),
                markeredgecolor=style(l)[0], label=l) for l in groups]
    h += [Line2D([], [], color=MUTED, linestyle=DASH_READ, lw=.9, marker="s", ms=2.4, label="read"),
          Line2D([], [], color=MUTED, linestyle=DASH_WRITE, lw=.9, marker="o", ms=2.4, label="write")]
    fig.legend(handles=h, loc="upper center", ncol=4, frameon=False,
               bbox_to_anchor=(.55, 1.06), columnspacing=1.1, handlelength=2.0)
    save(fig, out, "fig_timeseries")

def fig_phase(groups, out, width):
    ph = ["before", "during", "after"]
    fig, axes = plt.subplots(1, 2, figsize=(width * 2, width * .62))
    for ax, (idx, unit, title) in zip(axes, ((0, "ops/s", "aggregate YCSB th/put"),
                                             (1, "ms", "mean read latency"))):
        w, labs = .36, list(groups)
        for j, lab in enumerate(labs):
            col, _, _ = style(lab)
            vals, errs = [], [[], []]
            for p in ph:
                xs = [r.phases().get(p, (float("nan"),) * 3)[idx] for r in groups[lab]]
                xs = [x for x in xs if x == x]
                m = mean(xs); vals.append(m)
                errs[0].append(m - min(xs) if len(xs) > 1 else 0)
                errs[1].append(max(xs) - m if len(xs) > 1 else 0)
            xpos = [k + (j - (len(labs) - 1) / 2) * w for k in range(len(ph))]
            ax.bar(xpos, vals, w, color=col, alpha=.85, label=lab,
                   yerr=errs if any(errs[0] + errs[1]) else None,
                   error_kw=dict(ecolor=INK, elinewidth=.7, capsize=2))
        ax.set_xticks(range(len(ph))); ax.set_xticklabels(ph)
        ax.set_ylabel(unit); ax.set_title(title, fontsize=FS)
        ax.grid(True, axis="y", color=GRID, ls=(0, (0.7, 2.6)), lw=.6); ax.set_axisbelow(True)
        for sp in ("top", "right"): ax.spines[sp].set_visible(False)
    axes[0].legend(frameon=False, loc="upper left")
    save(fig, out, "fig_phase")

def fig_cpu(groups, out, width):
    hosts = sorted({h for g in groups.values() for r in g for h in r.cpu})
    if not hosts:
        print("  (no mpstat data -- skipping fig_cpu)"); return
    ph = ["before", "during", "after"]
    fig, axes = plt.subplots(1, 3, figsize=(width * 2, width * .95), sharey=True, sharex=True)
    labs = list(groups); w = .36
    for ax, p in zip(axes, ph):
        for j, lab in enumerate(labs):
            col, _, _ = style(lab)
            vals = [mean([r.cpu_phases().get(h, {}).get(p, float("nan")) for r in groups[lab]])
                    for h in hosts]
            ypos = [k + (j - (len(labs) - 1) / 2) * w for k in range(len(hosts))]
            ax.barh(ypos, vals, w, color=col, alpha=.85, label=lab)
        ax.set_title(p + " migration", fontsize=FS)
        ax.set_xlabel("CPU busy, % of 20 cores")
        ax.grid(True, axis="x", color=GRID, ls=(0, (0.7, 2.6)), lw=.6); ax.set_axisbelow(True)
        for sp in ("top", "right"): ax.spines[sp].set_visible(False)
    axes[0].set_yticks(range(len(hosts))); axes[0].set_yticklabels(hosts)
    axes[0].invert_yaxis()
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", ncol=len(l), frameon=False,
               bbox_to_anchor=(.55, 1.04), columnspacing=1.4)
    save(fig, out, "fig_cpu")

def fig_wholerun(groups, out, width):
    fig, axes = plt.subplots(1, 2, figsize=(width * 2, width * .5))
    labs = list(groups)
    for ax, (what, unit) in zip(axes, (("throughput", "aggregate ops/s"), ("latency", "ms"))):
        for i, lab in enumerate(labs):
            col, _, _ = style(lab)
            if what == "throughput":
                xs = [sum(o.get(("OVERALL", "Throughput(ops/sec)"), 0) for o in r.overall)
                      for r in groups[lab]]
                fmt = "{:,.0f}"
            else:
                xs = [mean([o.get(("READ", "AverageLatency(us)"), float("nan")) / 1000
                            for o in r.overall]) for r in groups[lab]]
                fmt = "{:.2f}"
            m = mean(xs)
            ax.barh(i, m, .5, color=col, alpha=.85,
                    xerr=([m - min(xs)], [max(xs) - m]) if len(xs) > 1 else None,
                    error_kw=dict(ecolor=INK, elinewidth=.7, capsize=2))
            ax.text(m * 1.04, i, fmt.format(m), va="center", fontsize=FS, color=INK)
        ax.set_yticks(range(len(labs)))
        ax.set_yticklabels(labs if ax is axes[0] else [""] * len(labs))
        ax.invert_yaxis()
        ax.set_xlim(0, max(xs) * 1.22)              # room for the value label
        ax.set_xlabel(unit); ax.set_title("whole run, " + what, fontsize=FS)
        for sp in ("top", "right", "left"): ax.spines[sp].set_visible(False)
    save(fig, out, "fig_whole_run")

# ---- main ----------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--width", type=float, default=3.33)
    ap.add_argument("--only", default="")
    ap.add_argument("runs", nargs="+", metavar="LABEL=RUNDIR")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    groups = {}
    for spec in a.runs:
        if "=" not in spec:
            raise SystemExit("expected LABEL=RUNDIR, got %r" % spec)
        lab, d = spec.split("=", 1)
        print("reading %-12s %s" % (lab, d))
        groups.setdefault(lab, []).append(Run(d))

    want = set(a.only.split(",")) if a.only else None
    for name, fn in (("window", fig_window), ("timeseries", fig_timeseries), ("phase", fig_phase),
                     ("cpu", fig_cpu), ("wholerun", fig_wholerun)):
        if want and name not in want:
            continue
        fn(groups, a.out, a.width)

if __name__ == "__main__":
    main()
