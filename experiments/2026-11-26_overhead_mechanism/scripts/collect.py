#!/usr/bin/env python3
"""Every number the figures draw, as one CSV. Run from the experiment directory.

usage: collect.py <out.csv>

Columns: arm,topology,mix,qr,before,dip,after,mig_s,lat_ms,
         leader_cpu,follower_cpu,machine_busy,nic_in_mb,nic_out_mb
Throughput/latency come from the same parse as before_after.py (and so as
tput_compare.py); CPU and NIC from the same parse as cpu_bands.py. The before band is
[mig_start-10, mig_start) in both cases.

CPU columns are the mean over the three CLIENT-FACING hosts (redis0/1/2, the donor
leaders' hosts). Those are the only hosts carrying client traffic before the migration;
redis3-redis9 sit at 0.2% busy and 0.0 MB/s until it starts.
"""
import sys, os, re, glob, datetime, collections, csv

HDR = "/users/entall/rd/experiments/2026-11-24_hdr_percentiles"
RUNS = [
    # arm, exp dir, topology label, mix, quorum reads
    ("NRq50", HDR + "/data/NR/exp",            "no replication", "50/50", "quorum"),
    ("R3q50", HDR + "/data/R3/exp",            "3 replicas",     "50/50", "quorum"),
    ("NRq95", HDR + "/data_95_5/NR/exp",       "no replication", "95/5",  "quorum"),
    ("R3q95", HDR + "/data_95_5/R3/exp",       "3 replicas",     "95/5",  "quorum"),
    ("L50",   "data/L50/exp",                  "leader-alone",   "50/50", "quorum"),
    ("L95",   "data/L95/exp",                  "leader-alone",   "95/5",  "quorum"),
    ("N50",   "data/N50/exp",                  "no replication", "50/50", "local"),
    ("Q50",   "data/Q50/exp",                  "3 replicas",     "50/50", "local"),
    ("N95",   "data/N95/exp",                  "no replication", "95/5",  "local"),
    ("Q95",   "data/Q95/exp",                  "3 replicas",     "95/5",  "local"),
]
FACING = ("redis0", "redis1", "redis2")
FMT = "%Y-%m-%d %H:%M:%S"
pat = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d):\d+ \d+ sec: \d+ operations; ([\d.]+) current ops/sec')
lat_pat = {op: re.compile(r'\[%s AverageLatency\(us\)=([\d.]+)\]' % op) for op in ("READ", "UPDATE")}


def hhmm(s):
    m = re.match(r'^(\d+):(\d\d):(\d\d)(?:\s*([AP])M)?$', s.strip())
    if not m:
        return None
    h, mi, se, ap = int(m.group(1)), int(m.group(2)), int(m.group(3)), m.group(4)
    if ap == "P" and h != 12:
        h += 12
    if ap == "A" and h == 12:
        h = 0
    return h * 3600 + mi * 60 + se


def last_segment(p):
    t = open(p, errors="ignore").read().splitlines()
    s = [i for i, l in enumerate(t) if l.startswith("Linux ")]
    return t[s[-1]:] if s else t


def mean(v):
    return sum(v) / len(v) if v else float("nan")


def go(run):
    s = open(os.path.join(run, "migration_window.txt"), errors="ignore").read()
    m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d:\d\d:\d\d)\.(\d+) ->", s)
    d = re.search(r"COLD-EXCLUDED[^\n]*?:\s+([\d.]+)s", s)
    local0, local_ms, dur = hhmm(m.group(1)), int(m.group(2)), float(d.group(1))

    # --- client side (UTC stamps, so anchor on the day of the first sample) ---
    per = []
    for f in sorted(glob.glob(os.path.join(run, "ycsb", "*", "tmp", "ycsb_output_ycsb*"))):
        if "load" in os.path.basename(f):
            continue
        txt = open(f, errors="ignore").read()
        c = {op: int(mm.group(1)) for op in ("READ", "UPDATE")
             for mm in [re.search(r'\[%s\], Operations, (\d+)' % op, txt)] if mm}
        tot = sum(c.values()) or 1
        mix = {k: v / tot for k, v in c.items()}
        tpd, latd = {}, {}
        for l in txt.splitlines():
            mm = pat.match(l)
            if not mm:
                continue
            t = datetime.datetime.strptime(mm.group(1), FMT)
            tpd[t] = float(mm.group(2))
            v = {op: float(p.search(l).group(1)) / 1000.0 for op, p in lat_pat.items() if p.search(l)}
            if v:
                latd[t] = v
        if tpd:
            per.append((tpd, latd, mix))
    anyt = min(min(x) for x, _, _ in per)
    tz = round((datetime.datetime.utcnow() - datetime.datetime.now()).total_seconds() / 3600)
    t0 = anyt.replace(hour=local0 // 3600, minute=local0 % 3600 // 60, second=local0 % 60,
                      microsecond=0) + datetime.timedelta(hours=tz, milliseconds=local_ms)
    while t0 < anyt - datetime.timedelta(hours=12):
        t0 += datetime.timedelta(days=1)
    while t0 > anyt + datetime.timedelta(hours=12):
        t0 -= datetime.timedelta(days=1)
    tp, la = collections.defaultdict(float), collections.defaultdict(list)
    for tpd, latd, mix in per:
        for t, v in tpd.items():
            tp[round((t - t0).total_seconds())] += v
        for t, v in latd.items():
            w = sum(mix.get(o, 0.0) for o in v) or 1.0
            la[round((t - t0).total_seconds())].append(
                (sum(v[o] * mix.get(o, 0.0) for o in v) / w, tpd.get(t, 0.0)))
    tp = {k: v / 1e3 for k, v in tp.items()}
    lam = {k: sum(a * w for a, w in v) / sum(w for _, w in v) for k, v in la.items() if sum(w for _, w in v)}
    before = mean([v for t, v in tp.items() if -10 <= t < 0])
    after = mean([v for t, v in tp.items() if dur + 5 <= t < dur + 20])
    dip = min([v for t, v in tp.items() if 0 <= t <= dur + 1] or [float("nan")])
    lat = mean([v for t, v in lam.items() if -10 <= t < 0])

    # --- server side (local stamps, so the band is in local seconds directly) ---
    a, z = local0 - 10, local0
    lead, foll, busy, nin, nout = [], [], [], [], []
    import yaml
    arm = os.path.join(os.path.dirname(run.rstrip("/")), "arm.txt")
    at = open(arm, errors="ignore").read() if os.path.exists(arm) else ""
    tn = re.search(r"topology[_a-z0-9]*\.yml", at)
    roles = {}
    if tn:
        tp_ = "/users/entall/rd/ansible/experiments/custom_scaleout_3to6/" + tn.group(0)
        if os.path.exists(tp_):
            for g in yaml.safe_load(open(tp_))["redisraft_shardgroups"]:
                for n in g["nodes"]:
                    roles[(n["host"], g["id"])] = "leader" if n["raft_id"] == 1 else "follower"
    for host in FACING:
        sg_of = {}
        for f in glob.glob(os.path.join(run, "logs", host, "tmp", "redis_logs", "%s_sg*.log" % host)):
            sg = re.search(r"_(sg\d+)\.log$", f).group(1)
            for l in open(f, errors="ignore"):
                if "just started" in l:
                    sg_of[int(l.split(":")[0])] = sg
                    break
        sd = os.path.join(run, "logs", host, "users", "entall", "systat_logs")
        cpu = collections.defaultdict(list)
        p = os.path.join(sd, "%s_pidstat.txt" % host)
        if os.path.exists(p):
            for l in last_segment(p):
                f = l.split()
                if len(f) >= 11 and f[-1] == "redis-server":
                    t = hhmm(" ".join(f[0:2]))
                    if t is not None and a <= t < z:
                        cpu[int(f[3])].append(float(f[8]))
        pc = {k: mean(v) for k, v in cpu.items()}
        lead.append(sum(c for k, c in pc.items() if roles.get((host, sg_of.get(k, "?"))) == "leader"))
        foll.append(sum(c for k, c in pc.items() if roles.get((host, sg_of.get(k, "?"))) == "follower"))
        p = os.path.join(sd, "%s_mpstat.txt" % host)
        if os.path.exists(p):
            v = [100.0 - float(l.split()[-1]) for l in last_segment(p)
                 if len(l.split()) >= 13 and l.split()[2] == "all"
                 and hhmm(" ".join(l.split()[0:2])) is not None
                 and a <= hhmm(" ".join(l.split()[0:2])) < z]
            busy.append(mean(v))
        p = os.path.join(sd, "%s_ifstat.txt" % host)
        if os.path.exists(p):
            for l in open(p, errors="ignore"):
                f = l.split()
                if len(f) == 5 and ":" in f[0] and hhmm(f[0]) is not None and a <= hhmm(f[0]) < z:
                    nin.append(float(f[3]) / 1000.0)
                    nout.append(float(f[4]) / 1000.0)
    return dict(before=before, dip=dip, after=after, mig_s=dur, lat_ms=lat,
                leader_cpu=mean(lead), follower_cpu=mean(foll), machine_busy=mean(busy),
                nic_in_mb=mean(nin), nic_out_mb=mean(nout))


out = sys.argv[1] if len(sys.argv) > 1 else "csv/runs.csv"
cols = ["arm", "topology", "mix", "qr", "before", "dip", "after", "mig_s", "lat_ms",
        "leader_cpu", "follower_cpu", "machine_busy", "nic_in_mb", "nic_out_mb"]
with open(out, "w", newline="") as fh:
    w = csv.DictWriter(fh, cols)
    w.writeheader()
    for arm, run, topo, mix, qr in RUNS:
        if not os.path.isdir(run):
            print("MISSING %s (%s)" % (arm, run), file=sys.stderr)
            continue
        r = go(run)
        r.update(arm=arm, topology=topo, mix=mix, qr=qr)
        w.writerow({k: (("%.2f" % r[k]) if isinstance(r[k], float) else r[k]) for k in cols})
        print("%-6s %-15s %-6s %-7s before %6.1f  leader %5.1f%%  foll %5.1f%%  busy %4.1f%%  nic %5.1f/%5.1f"
              % (arm, topo, mix, qr, r["before"], r["leader_cpu"], r["follower_cpu"],
                 r["machine_busy"], r["nic_in_mb"], r["nic_out_mb"]))
print("\nwrote %s" % out, file=sys.stderr)
