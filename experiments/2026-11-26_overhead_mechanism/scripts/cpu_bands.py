#!/usr/bin/env python3
"""Where the CPU and the NIC bytes actually go, per host and per redis instance.

usage: cpu_bands.py <run>/exp [<run>/exp ...]

The harness already records this in every run (ansible/tasks/monitor/start_monitoring.yml):
  <host>_pidstat.txt   per redis-server PROCESS %CPU, 1 s
  <host>_mpstat.txt    whole-machine %usr/%sys/%idle, 1 s   (of 20 CPUs, so 2000% total)
  <host>_ifstat.txt    per-interface KB/s in and out, 1 s   (ens1f1np1 is the 25 GbE port)
All three carry LOCAL wall-clock stamps, and so does migration_window.txt, so the bands
need no timezone handling (unlike the YCSB logs, which are UTC).

Bands: before = [start-10, start), during = [start, start+dur), after = [start+dur+5, +20).

A pid is attributed to a shardgroup through logs/<host>/tmp/redis_logs/<host>_<sg>.log,
whose "just started" line carries pid=. The role comes from the topology named in arm.txt:
raft_id 1 is the group's leader, which is the node clients talk to.
"""
import sys, os, re, glob, datetime, collections

CPUS = 20


def hhmm(s):
    """'06:18:29 PM' or '18:18:29' -> seconds since midnight."""
    s = s.strip()
    m = re.match(r'^(\d+):(\d\d):(\d\d)(?:\s*([AP])M)?$', s)
    if not m:
        return None
    h, mi, se, ap = int(m.group(1)), int(m.group(2)), int(m.group(3)), m.group(4)
    if ap == "P" and h != 12:
        h += 12
    if ap == "A" and h == 12:
        h = 0
    return h * 3600 + mi * 60 + se


def last_segment(path):
    """pidstat/mpstat append with >>, and print a 'Linux ...' banner on each start.
    Only the last banner's samples belong to this run."""
    txt = open(path, errors="ignore").read().splitlines()
    starts = [i for i, l in enumerate(txt) if l.startswith("Linux ")]
    return txt[starts[-1]:] if starts else txt


def bands(run):
    s = open(os.path.join(run, "migration_window.txt"), errors="ignore").read()
    m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d:\d\d:\d\d)\.\d+ ->", s)
    d = re.search(r"COLD-EXCLUDED[^\n]*?:\s+([\d.]+)s", s)
    t0, dur = hhmm(m.group(1)), float(d.group(1))
    return {"before": (t0 - 10, t0), "during": (t0, t0 + dur),
            "after": (t0 + dur + 5, t0 + dur + 20)}, dur


def topo_roles(run):
    """(host, sg) -> 'leader'|'follower', from the topology this run was given."""
    arm = os.path.join(os.path.dirname(run.rstrip("/")), "arm.txt")
    txt = open(arm, errors="ignore").read() if os.path.exists(arm) else ""
    m = re.search(r"topology[_a-z0-9]*\.yml", txt)
    if not m:
        return {}, "?"
    name = m.group(0)
    path = "/users/entall/rd/ansible/experiments/custom_scaleout_3to6/" + name
    if not os.path.exists(path):
        return {}, name
    import yaml
    roles = {}
    for g in yaml.safe_load(open(path))["redisraft_shardgroups"]:
        for n in g["nodes"]:
            roles[(n["host"], g["id"])] = ("leader" if n["raft_id"] == 1 else "follower", g["role"])
    return roles, name


def pid_map(run, host):
    """pid -> sg, from the redis logs of this host."""
    out = {}
    for f in glob.glob(os.path.join(run, "logs", host, "tmp", "redis_logs", "%s_sg*.log" % host)):
        sg = re.search(r"_(sg\d+)\.log$", f).group(1)
        with open(f, errors="ignore") as fh:
            for l in fh:
                m = re.search(r"just started", l)
                if m:
                    out[int(l.split(":")[0])] = sg
                    break
    return out


def go(run):
    bd, dur = bands(run)
    roles, topo = topo_roles(run)
    hosts = sorted((os.path.basename(p) for p in glob.glob(os.path.join(run, "logs", "redis*"))),
                   key=lambda h: int(h[5:]))
    print("\n=== %s" % run)
    print("    topology=%s   migration %.2f s   bands: before %s  during %s  after %s"
          % (topo, dur, *("%s-%s" % (a, b) for a, b in bd.values())))
    for host in hosts:
        sg_of = pid_map(run, host)
        if not sg_of:
            continue
        sd = os.path.join(run, "logs", host, "users", "entall", "systat_logs")
        # per-process CPU
        cpu = {b: collections.defaultdict(list) for b in bd}          # band -> pid -> [%cpu]
        p = os.path.join(sd, "%s_pidstat.txt" % host)
        if os.path.exists(p):
            for l in last_segment(p):
                f = l.split()
                if len(f) >= 10 and f[-1] == "redis-server":
                    t = hhmm(" ".join(f[0:2]))
                    if t is None:
                        continue
                    for b, (a, z) in bd.items():
                        if a <= t < z:
                            cpu[b][int(f[3])].append(float(f[8]))
        # whole-machine idle
        idle = {b: [] for b in bd}
        p = os.path.join(sd, "%s_mpstat.txt" % host)
        if os.path.exists(p):
            for l in last_segment(p):
                f = l.split()
                if len(f) >= 13 and f[2] == "all":
                    t = hhmm(" ".join(f[0:2]))
                    if t is None:
                        continue
                    for b, (a, z) in bd.items():
                        if a <= t < z:
                            idle[b].append(float(f[-1]))
        # 25 GbE traffic
        nic = {b: [] for b in bd}
        p = os.path.join(sd, "%s_ifstat.txt" % host)
        if os.path.exists(p):
            cols, seg = None, open(p, errors="ignore").read().splitlines()
            for l in seg:
                if "ens1f1np1" in l and "Time" in l:
                    cols = l.split()
                f = l.split()
                if len(f) == 5 and ":" in f[0]:
                    t = hhmm(f[0])
                    if t is None:
                        continue
                    for b, (a, z) in bd.items():
                        if a <= t < z:
                            nic[b].append((float(f[3]), float(f[4])))

        def mean(v):
            return sum(v) / len(v) if v else float("nan")

        for b in ("before", "during", "after"):
            per = {pid: mean(v) for pid, v in cpu[b].items()}
            if not per and not idle[b]:
                continue
            lead = sum(c for pid, c in per.items()
                       if roles.get((host, sg_of.get(pid, "?")), ("?",))[0] == "leader")
            foll = sum(c for pid, c in per.items()
                       if roles.get((host, sg_of.get(pid, "?")), ("?",))[0] == "follower")
            det = " ".join("%s/%s %.0f%%" % (sg_of.get(pid, "?"),
                                             roles.get((host, sg_of.get(pid, "?")), ("?", "?"))[0][:1].upper(), c)
                           for pid, c in sorted(per.items(), key=lambda kv: -kv[1]))
            ni = mean([x for x, _ in nic[b]]) / 1000.0
            no = mean([x for _, x in nic[b]]) / 1000.0
            print("  %-7s %-7s redis %6.0f%% of %d00%%  (leader %5.0f%%  followers %5.0f%%)  "
                  "machine busy %5.1f%%  25GbE %6.1f/%6.1f MB/s   %s"
                  % (host, b, lead + foll, CPUS, lead, foll, 100.0 - mean(idle[b]), ni, no, det))
        print()


for r in sys.argv[1:]:
    go(r)
