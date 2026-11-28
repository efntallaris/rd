#!/usr/bin/env python3
"""Count writes the DONOR accepted for a slot it had already written-flipped away.

Why this number matters (2026-11-19). A donor RDMA-copies a batch, BACKPATCH ships the
writes that landed during the copy, then WRITE_FLIP hands the slots to the recipient. A
write that commits on the donor after the backpatch cut-off, for a slot already flipped,
is never shipped: the recipient's merged copy is stale by exactly that write, and a later
read of the recipient -- correctly authoritative, rflags bit0 set -- returns the old value.

Measured on the link-disjoint placement:
    D3_r1 (deep, depth 2)  112574 post-flip writes to the recipient,  7 donor escapes -> 2 violating keys
    D5_r1 (deep, depth 3)  113869 post-flip writes to the recipient,  3 donor escapes -> 1 violating key
Escapes track violating keys one for one, which is what identifies this as the cause
rather than a correlate.

Needs the 2026-11-19 history fields (wall, slot); older runs lack them and are skipped.
Usage: donor_escapes.py <run_dir> [run_dir ...]       run_dir holds exp/ and lincheck/
"""
import sys, os, re, json, datetime, collections

MONTHS = {m: i + 1 for i, m in enumerate(
    "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())}
DONOR_GROUPS = (("redis0", "sg1"), ("redis1", "sg2"), ("redis2", "sg3"))
LOCAL_UTC_OFFSET_H = 7          # servers log local time; history `wall` is epoch ms


def flips(run):
    """[(lo, hi, epoch_ms)] for every donor WRITE_FLIP in this run."""
    out = []
    for host, grp in DONOR_GROUPS:
        p = os.path.join(run, "exp", "logs", host, "tmp", "redis_logs", "%s_%s.log" % (host, grp))
        if not os.path.exists(p):
            continue
        for line in open(p, errors="replace"):
            m = re.search(r"(\d{2}) (\w{3}) (\d{4}) (\d{2}):(\d{2}):(\d{2})\.(\d{3})"
                          r".*WRITE_FLIP applied: write-redirect (\d+)\.\.(\d+)", line)
            if not m:
                continue
            d, mon, y, H, M, S, ms, lo, hi = m.groups()
            t = datetime.datetime(int(y), MONTHS[mon], int(d), int(H), int(M), int(S), int(ms) * 1000)
            ep = (t - datetime.datetime(1970, 1, 1)).total_seconds() * 1000 \
                 + LOCAL_UTC_OFFSET_H * 3600 * 1000
            out.append((int(lo), int(hi), ep))
    return out


def donor_endpoints(run):
    """Donor leader endpoints, from the ones the history actually used for writes."""
    return {"10.10.1.1:8000", "10.10.1.2:8001", "10.10.1.3:8002"}


def analyse(run):
    fl = flips(run)
    hist = os.path.join(run, "lincheck", "history.jsonl")
    if not fl or not os.path.exists(hist):
        print("%-28s no flips or no history" % os.path.basename(run)); return
    def flip_of(s):
        for lo, hi, ep in fl:
            if lo <= s <= hi:
                return ep
        return None
    donors = donor_endpoints(run)
    post = collections.Counter(); lat = []; no_fields = 0
    for line in open(hist, errors="replace"):
        try: r = json.loads(line)
        except Exception: continue
        if r.get("op") not in ("set", "del") or r.get("status") != "ok":
            continue
        if "wall" not in r or "slot" not in r:
            no_fields += 1; continue
        f = flip_of(r["slot"])
        if f is None or r["wall"] <= f:
            continue
        if r["src"] in donors:
            post["donor"] += 1; lat.append(r["wall"] - f)
        else:
            post["recipient"] += 1
    if no_fields:
        print("%-28s SKIP (%d records lack wall/slot: pre-instrumentation run)"
              % (os.path.basename(run), no_fields)); return
    viol = "?"
    rp = os.path.join(run, "lincheck", "check", "lincheck_result.json")
    if os.path.exists(rp):
        d = json.load(open(rp))
        viol = sum(1 for e in d.get("per_key", []) if e.get("result") != "Ok")
    lat.sort()
    print("%-28s post-flip: recip=%-7d donor=%-3d  %s violating=%s"
          % (os.path.basename(run), post["recipient"], post["donor"],
             ("median=%4.0fms max=%4.0fms" % (lat[len(lat)//2], lat[-1])) if lat else " " * 24,
             viol))


if __name__ == "__main__":
    for r in sys.argv[1:]:
        analyse(r)
