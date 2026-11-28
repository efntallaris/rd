#!/usr/bin/env python3
"""Per-CHUNK timings for one recipient group. usage: scripts_chunk.py <run> <group>

CHUNK_SLOTS=171 and a round moves 683 slots, so each round is 4 chunks (171/171/171/169)
and a pair's 2730 slots are 16 chunks. The round-level breakdown collapses each group of
four into one bar.
"""
import sys, os, re, glob, datetime
run, group = sys.argv[1], sys.argv[2]
exp = os.path.join(run, "exp")
w = open(os.path.join(exp, "migration_window.txt"), errors="ignore").read()
m = re.search(r"COLD-EXCLUDED[^\[]*\[(\d\d):(\d\d):(\d\d)\.(\d+) ->", w)
h, mi, se, ms = (int(x) for x in m.groups())
t0 = h*3600 + mi*60 + se + ms/1000.0
TS = re.compile(r"^\d+:\w+ \d+ \w+ \d+ (\d\d):(\d\d):(\d\d)\.(\d+) ")
def t(line):
    g = TS.match(line)
    return (int(g.group(1))*3600 + int(g.group(2))*60 + int(g.group(3)) + int(g.group(4))/1000.0 - t0) if g else None

def logs(pat):
    return sorted(glob.glob(os.path.join(exp, "logs", "*", "tmp", "redis_logs", pat)))

# recipient leader: DONE-SLOTS-CHUNK (arrival) and PERCHUNK REPL/INDEX (per-chunk work)
arr, repl, idx = [], [], []
for f in logs("*_%s.log" % group):
    for l in open(f, errors="ignore"):
        tt = t(l)
        if tt is None: continue
        if "DONE-SLOTS-CHUNK" in l:
            g = re.search(r"mig_id=(\d+) seq=(\d+) n_slots=(\d+)", l)
            if g: arr.append((int(g.group(1)), int(g.group(2)), int(g.group(3)), tt))
        elif "PERCHUNK REPL" in l:
            g = re.search(r"mig_id=(\d+) slot0=(\d+) seq=(\d+)", l)
            if g: repl.append((int(g.group(1)), int(g.group(3)), tt))
        elif "PERCHUNK INDEX" in l:
            g = re.search(r"mig_id=(\d+) slot0=(\d+) seq=(\d+)", l)
            if g: idx.append((int(g.group(1)), int(g.group(3)), tt))
arr.sort(); repl.sort(); idx.sort()
print("%s  %s" % (run, group))
print("  chunks arrived: %d   PERCHUNK REPL: %d   PERCHUNK INDEX: %d" % (len(arr), len(repl), len(idx)))
if arr:
    print("  %-5s %-4s %-7s %9s %9s" % ("round", "seq", "slots", "arrive", "gap"))
    prev = None
    for r, s, n, tt in arr:
        print("  %-5d %-4d %-7d %8.3f %9s" % (r, s, n, tt, "" if prev is None else "%.3f" % (tt-prev)))
        prev = tt
    gaps = [arr[i][3]-arr[i-1][3] for i in range(1, len(arr)) if arr[i][1] != 0]
    print("  mean intra-round chunk gap: %.3f s over %d gaps" % (sum(gaps)/len(gaps), len(gaps)))
