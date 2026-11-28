#!/usr/bin/env python3
"""The raw per-client YCSB summary block of each run, as CSV.

These are the numbers the YCSB clients report for THEMSELVES at the end of the run -- not the
per-second series the figures are drawn from. They cover the WHOLE run (ramp-up, the 3-group
phase, the migration and the 6-group phase), so they are a blend and must not be compared with
the before/after bands tput_compare.py prints.

The harness runs YCSB with measurementtype=timeseries, which reports avg/min/max and a
one-second latency series but NO percentiles. MaxLatency is therefore a single worst operation,
not a tail statistic.

usage: ycsb_overall.py <out.csv> <label> <run/exp> [<label> <run/exp> ...]
"""
import sys, glob, os, csv

out, args = sys.argv[1], sys.argv[2:]
if not args or len(args) % 2:
    raise SystemExit(__doc__)

w = csv.writer(open(out, "w", newline=""))
w.writerow(["run", "client", "runtime_s", "throughput_ops_s", "op",
            "operations", "avg_latency_ms", "min_latency_ms", "max_latency_ms", "return_ok"])

for lab, run in zip(args[0::2], args[1::2]):
    for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*"))):
        if "load" in os.path.basename(f):
            continue
        cli = os.path.basename(os.path.dirname(os.path.dirname(f)))
        s = {}
        for l in open(f, errors="ignore"):
            if not l.startswith("["):
                continue
            p = [x.strip() for x in l.split(",")]
            # skip the timeseries buckets, whose middle field is a bucket number
            if len(p) == 3 and not p[1].lstrip("-").replace(".", "", 1).isdigit():
                s[(p[0].strip("[]"), p[1])] = p[2]
        g = lambda a, b: s.get((a, b))
        rt = float(g("OVERALL", "RunTime(ms)")) / 1000
        tp = float(g("OVERALL", "Throughput(ops/sec)"))
        for op in ("READ", "UPDATE", "READ-FAILED", "UPDATE-FAILED", "CLEANUP"):
            if (op, "Operations") not in s:
                continue
            w.writerow([lab, cli, "%.2f" % rt, "%.1f" % tp, op, g(op, "Operations"),
                        "%.3f" % (float(g(op, "AverageLatency(us)")) / 1000),
                        "%.3f" % (float(g(op, "MinLatency(us)")) / 1000),
                        "%.3f" % (float(g(op, "MaxLatency(us)")) / 1000),
                        g(op, "Return=OK") or ""])
print("wrote %s" % out)
