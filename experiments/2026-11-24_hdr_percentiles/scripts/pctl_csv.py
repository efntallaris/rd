#!/usr/bin/env python3
"""The HdrHistogram percentile block of each YCSB client, as CSV.

measurementtype=timeseries+hdrhistogram makes YCSB export a second summary under "Hdr<OP>",
which carries the percentiles the plain timeseries block has none of. This reads those lines
straight out of each client's ycsb_output file:

    [HdrREAD], 99thPercentileLatency(us), 12345

PER CLIENT, deliberately. Percentiles from two clients cannot be combined by averaging them --
the mean of two p99s is not the p99 of the union -- so there is no "both clients" row here.
The two clients run the same workload at the same thread count against the same cluster and
their operation counts agree to a fraction of a percent, so the union's p99 lies between them;
report the pair, or the worse of the two, not an average.

usage: pctl_csv.py <out.csv> <label> <run/exp> [<label> <run/exp> ...]
"""
import sys, os, glob, csv, re

out, args = sys.argv[1], sys.argv[2:]
if not args or len(args) % 2:
    raise SystemExit(__doc__)

# [HdrREAD], 99thPercentileLatency(us), 12345   /   [HdrREAD], 99.9PercentileLatency(us), 23456
PCT = re.compile(r"^\[Hdr(\w[\w-]*)\], ([\d.]+)(?:th|st|nd|rd)?PercentileLatency\(us\), ([\d.]+)")
SCL = re.compile(r"^\[Hdr(\w[\w-]*)\], (Operations|AverageLatency\(us\)|MinLatency\(us\)|MaxLatency\(us\)), ([\d.]+)")

rows = []
for lab, run in zip(args[0::2], args[1::2]):
    files = [f for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*")))
             if "load" not in os.path.basename(f)]
    if not files:
        sys.stderr.write("no YCSB output under %s\n" % run)
    for f in files:
        cli = os.path.basename(os.path.dirname(os.path.dirname(f)))
        pct, scl = {}, {}
        for l in open(f, errors="ignore"):
            m = PCT.match(l)
            if m:
                pct.setdefault(m.group(1), {})[float(m.group(2))] = float(m.group(3))
                continue
            m = SCL.match(l)
            if m:
                scl.setdefault(m.group(1), {})[m.group(2)] = float(m.group(3))
        if not pct:
            sys.stderr.write("%s %s: NO Hdr percentile block -- was this run with "
                             "measurementtype=timeseries+hdrhistogram?\n" % (lab, cli))
        for op in sorted(pct):
            s = scl.get(op, {})
            for p in sorted(pct[op]):
                rows.append([lab, cli, op, ("%g" % p), "%.3f" % (pct[op][p] / 1000.0),
                             int(s.get("Operations", 0)),
                             "%.3f" % (s.get("AverageLatency(us)", float("nan")) / 1000.0),
                             "%.3f" % (s.get("MinLatency(us)", float("nan")) / 1000.0),
                             "%.3f" % (s.get("MaxLatency(us)", float("nan")) / 1000.0)])

w = csv.writer(open(out, "w", newline=""))
w.writerow(["run", "client", "op", "percentile", "latency_ms",
            "operations", "avg_latency_ms", "min_latency_ms", "max_latency_ms"])
w.writerows(rows)
print("wrote %s (%d rows)" % (out, len(rows)))

# a readable table on stdout as well
cur = None
for r in rows:
    key = (r[0], r[1], r[2])
    if key != cur:
        cur = key
        print("\n%-16s %-6s %-7s  n=%d  avg %s ms  max %s ms" % (r[0], r[1], r[2], r[5], r[6], r[8]))
    print("    p%-6s %8s ms" % (r[3], r[4]))
