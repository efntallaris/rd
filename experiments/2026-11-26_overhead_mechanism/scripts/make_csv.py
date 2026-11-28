#!/usr/bin/env python3
"""The CSVs behind the figures: per-run summary, the decomposition, per-second YCSB,
and whole-run percentiles. Run from the experiment directory; writes into csv/.
"""
import os, re, glob, csv, datetime, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import figstyle as S

HDR = "/users/entall/rd/experiments/2026-11-24_hdr_percentiles"
RUNS = [  # scenario, exp dir, topology, mix, quorum reads, run date
    ("NRq50", HDR + "/data/NR/exp",      "no replication", "50/50", "quorum", "2026-11-24"),
    ("R3q50", HDR + "/data/R3/exp",      "3 replicas",     "50/50", "quorum", "2026-11-24"),
    ("NRq95", HDR + "/data_95_5/NR/exp", "no replication", "95/5",  "quorum", "2026-11-24"),
    ("R3q95", HDR + "/data_95_5/R3/exp", "3 replicas",     "95/5",  "quorum", "2026-11-24"),
    ("L50",   "data/L50/exp",            "leader-alone",   "50/50", "quorum", "2026-11-26"),
    ("L95",   "data/L95/exp",            "leader-alone",   "95/5",  "quorum", "2026-11-26"),
    ("N50",   "data/N50/exp",            "no replication", "50/50", "local",  "2026-11-26"),
    ("Q50",   "data/Q50/exp",            "3 replicas",     "50/50", "local",  "2026-11-26"),
    ("N95",   "data/N95/exp",            "no replication", "95/5",  "local",  "2026-11-26"),
    ("Q95",   "data/Q95/exp",            "3 replicas",     "95/5",  "local",  "2026-11-26"),
]
FMT = "%Y-%m-%d %H:%M:%S"
pat = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d):\d+ \d+ sec: \d+ operations; ([\d.]+) current ops/sec')
lat_pat = {op: re.compile(r'\[%s AverageLatency\(us\)=([\d.]+)\]' % op) for op in ("READ", "UPDATE")}


def win(run):
    s = open(os.path.join(run, "migration_window.txt"), errors="ignore").read()
    m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d):(\d\d):(\d\d)\.(\d+) ->", s)
    d = re.search(r"COLD-EXCLUDED[^\n]*?:\s+([\d.]+)s", s)
    return tuple(int(x) for x in m.groups()), float(d.group(1))


# ---- per-second, per-client ----
sec = open("csv/ycsb_per_second.csv", "w", newline="")
ws = csv.writer(sec)
ws.writerow(["scenario", "topology", "mix", "quorum_reads", "client", "t_s",
             "throughput_kops", "read_avg_lat_ms", "update_avg_lat_ms"])
for arm, run, topo, mix, qr, _ in RUNS:
    if not os.path.isdir(run):
        continue
    hms, dur = win(run)
    files = [f for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*")))
             if "load" not in os.path.basename(f)]
    rows, anyt = [], None
    for f in files:
        host = f.split("/ycsb/")[1].split("/")[0]
        for l in open(f, errors="ignore"):
            m = pat.match(l)
            if not m:
                continue
            t = datetime.datetime.strptime(m.group(1), FMT)
            anyt = t if anyt is None else min(anyt, t)
            v = {op: float(p.search(l).group(1)) / 1000.0 for op, p in lat_pat.items() if p.search(l)}
            rows.append((host, t, float(m.group(2)) / 1e3, v.get("READ"), v.get("UPDATE")))
    h, mi, se, ms = hms
    tz = round((datetime.datetime.utcnow() - datetime.datetime.now()).total_seconds() / 3600)
    t0 = anyt.replace(hour=h, minute=mi, second=se, microsecond=0) + datetime.timedelta(hours=tz,
                                                                                        milliseconds=ms)
    while t0 < anyt - datetime.timedelta(hours=12):
        t0 += datetime.timedelta(days=1)
    while t0 > anyt + datetime.timedelta(hours=12):
        t0 -= datetime.timedelta(days=1)
    for host, t, tp, r, u in sorted(rows, key=lambda x: (x[0], x[1])):
        ws.writerow([arm, topo, mix, qr, host, "%.0f" % (t - t0).total_seconds(),
                     "%.3f" % tp, "" if r is None else "%.3f" % r,
                     "" if u is None else "%.3f" % u])
sec.close()

# ---- whole-run percentiles, per client, per op ----
pc = open("csv/percentiles.csv", "w", newline="")
wp = csv.writer(pc)
wp.writerow(["scenario", "topology", "mix", "quorum_reads", "client", "op",
             "operations", "p50_ms", "p90_ms", "p95_ms", "p99_ms", "p99_9_ms", "p99_99_ms"])
for arm, run, topo, mix, qr, _ in RUNS:
    if not os.path.isdir(run):
        continue
    for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*"))):
        if "load" in os.path.basename(f):
            continue
        host = f.split("/ycsb/")[1].split("/")[0]
        txt = open(f, errors="ignore").read()
        for op in ("READ", "UPDATE"):
            n = re.search(r'\[%s\], Operations, (\d+)' % op, txt)
            # YCSB writes "50thPercentileLatency" but "99.9PercentileLatency": the ordinal
            # suffix appears only on integer percentiles.
            d = dict(re.findall(r'\[Hdr%s\], ([\d.]+)(?:th|st|nd|rd)?PercentileLatency\(us\), ([\d.]+)' % op, txt))
            if not (n and d):
                continue
            wp.writerow([arm, topo, mix, qr, host, op, n.group(1)]
                        + ["" if k not in d else "%.3f" % (float(d[k]) / 1000.0)
                           for k in ("50", "90", "95", "99", "99.9", "99.99")])
pc.close()

# ---- the decomposition ----
d = S.load()
dec = open("csv/decomposition.csv", "w", newline="")
wd = csv.writer(dec)
wd.writerow(["mix", "norepl_quorum", "rep3_quorum", "norepl_local", "rep3_local",
             "total_deficit_kops", "total_deficit_pct",
             "write_path_kops", "read_path_kops",
             "quorum_read_cost_1node_kops", "quorum_read_cost_3node_kops"])
for mx, name in (("50", "50/50"), ("95", "95/5")):
    nq, rq = d["NRq" + mx]["before"], d["R3q" + mx]["before"]
    nl, rl = d["N" + mx]["before"], d["Q" + mx]["before"]
    tot, wr = nq - rq, nl - rl
    q1, q3 = nl - nq, rl - rq
    wd.writerow([name] + ["%.1f" % v for v in (nq, rq, nl, rl, tot)]
                + ["%.1f" % (100 * (rq / nq - 1))]
                + ["%.1f" % v for v in (wr, q3 - q1, q1, q3)])
dec.close()

print("csv/runs.csv            one row per run: throughput bands, latency, leader/follower CPU, NIC")
print("csv/decomposition.csv   the write-path / read-path split")
print("csv/ycsb_per_second.csv per-second throughput and latency, per client")
print("csv/percentiles.csv     whole-run p50..p99.99 per client per op")
