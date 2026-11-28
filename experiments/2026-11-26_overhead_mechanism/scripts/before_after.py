#!/usr/bin/env python3
"""One run's client-visible numbers, printed as one block.

usage: before_after.py <run>/exp

Parses the SAME per-second YCSB status lines as tput_compare.py and ycsb_csv.py, and
uses the SAME bands, so these numbers are directly comparable with the 2026-11-24 set:
  before  mean over t in [-10, 0)      relative to the COLD-EXCLUDED migration start
  dip     min over t in [0, dur+1]
  after   mean over t in [dur+5, dur+20)
Also prints the whole-run op counts (so the read/write mix is verified, not assumed)
and the whole-run percentiles per client, when the Hdr half of the measurement ran.
"""
import sys, os, re, glob, datetime

run = sys.argv[1]
FMT = "%Y-%m-%d %H:%M:%S"
pat = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d):\d+ \d+ sec: \d+ operations; ([\d.]+) current ops/sec')
lat_pat = {op: re.compile(r'\[%s AverageLatency\(us\)=([\d.]+)\]' % op) for op in ("READ", "UPDATE")}


def mix_of(path):
    """{op: fraction} from this client's end-of-run operation counts."""
    txt = open(path, errors="ignore").read()
    c = {op: int(m.group(1)) for op in ("READ", "UPDATE")
         for m in [re.search(r'\[%s\], Operations, (\d+)' % op, txt)] if m}
    tot = sum(c.values())
    return {op: n / tot for op, n in c.items()} if tot else {}


def window():
    s = open(os.path.join(run, "migration_window.txt"), errors="ignore").read()
    m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d):(\d\d):(\d\d)\.(\d+) ->", s)
    d = re.search(r"COLD-EXCLUDED[^\n]*?:\s+([\d.]+)s", s)
    if not (m and d):
        return None, None
    return tuple(int(x) for x in m.groups()), float(d.group(1))


files = [f for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*")))
         if "load" not in os.path.basename(f)]
per = []
for f in files:
    d, lat = {}, {}
    for l in open(f, errors="ignore"):
        m = pat.match(l)
        if not m:
            continue
        t = datetime.datetime.strptime(m.group(1), FMT)
        d[t] = float(m.group(2))
        vals = {op: float(p.search(l).group(1)) / 1000.0 for op, p in lat_pat.items() if p.search(l)}
        if vals:
            lat[t] = vals
    if d:
        per.append((d, lat, mix_of(f)))

hms, dur = window()
if not per or hms is None:
    print("no YCSB series / no migration window under %s" % run)
    sys.exit(0)

anyt = min(min(d) for d, _, _ in per)
h, mi, se, ms = hms
tz = round((datetime.datetime.utcnow() - datetime.datetime.now()).total_seconds() / 3600)
t0 = anyt.replace(hour=h, minute=mi, second=se, microsecond=0) + datetime.timedelta(hours=tz, milliseconds=ms)
while t0 < anyt - datetime.timedelta(hours=12):
    t0 += datetime.timedelta(days=1)
while t0 > anyt + datetime.timedelta(hours=12):
    t0 -= datetime.timedelta(days=1)

tp, la = {}, {}
for d, lat, mix in per:
    for t, v in d.items():
        k = round((t - t0).total_seconds())
        tp[k] = tp.get(k, 0.0) + v
    for t, v in lat.items():
        k = round((t - t0).total_seconds())
        w = sum(mix.get(op, 0.0) for op in v) or 1.0
        la.setdefault(k, []).append((sum(v[op] * mix.get(op, 0.0) for op in v) / w, d.get(t, 0.0)))
la = {k: (sum(a * w for a, w in v) / sum(w for _, w in v)) if sum(w for _, w in v) else None
      for k, v in la.items()}
tp = {k: v / 1e3 for k, v in tp.items()}


def band(s, a, b):
    v = [x for t, x in s.items() if a <= t < b and x is not None and x == x]
    return (sum(v) / len(v)) if v else float("nan")


b, a = band(tp, -10, 0), band(tp, dur + 5, dur + 20)
dip = min([v for t, v in tp.items() if 0 <= t <= dur + 1] or [float("nan")])
nb = len([t for t in tp if -10 <= t < 0])
na = len([t for t in tp if dur + 5 <= t < dur + 20])
print("THROUGHPUT kops/s (sum over %d clients)   before %.1f (n=%d)   dip %.1f   after %.1f (n=%d)   mig %.2f s"
      % (len(per), b, nb, dip, a, na, dur))
print("MEAN LATENCY ms (mix- and throughput-weighted)     before %.2f            peak %.2f   after %.2f"
      % (band(la, -10, 0), max([v for t, v in la.items() if v is not None and 0 <= t <= dur + 1] or [float("nan")]),
         band(la, dur + 5, dur + 20)))

# Whole-run op counts and percentiles, per client, from the end-of-run summary block.
for f in files:
    txt = open(f, errors="ignore").read()
    host = f.split("/ycsb/")[1].split("/")[0]
    cnt = {op: int(m.group(1)) for op in ("READ", "UPDATE")
           for m in [re.search(r'\[%s\], Operations, (\d+)' % op, txt)] if m}
    tot = sum(cnt.values()) or 1
    mix = "  ".join("%s %d (%.1f%%)" % (k, v, 100.0 * v / tot) for k, v in sorted(cnt.items()))
    ops = re.search(r'\[OVERALL\], Throughput\(ops/sec\), ([\d.]+)', txt)
    print("  %-7s %s   overall %s ops/s" % (host, mix, ops.group(1) if ops else "?"))
    for op in ("READ", "UPDATE"):
        pct = re.findall(r'\[Hdr%s\], ([\d.]+)(?:th|st|nd|rd)?PercentileLatency\(us\), ([\d.]+)' % op, txt)
        if pct:
            print("  %-7s %-6s %s" % ("", op, "  ".join("p%s %.2f" % (p, float(v) / 1000.0) for p, v in pct)))
