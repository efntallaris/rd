#!/usr/bin/env python3
"""Full routing picture for every non-linearizable read.

usage: route.py <history.jsonl>

Needs `src` on BOTH reads and writes (LinHistoryClient, 2026-11-11 evening).
Earlier histories carry it on reads only; this says so rather than guessing.

Why: every mechanism proposed for the 5-replica stale reads has been a guess
about where the writes went. Reads were instrumented, writes were not. With
both, each stale read reduces to four facts that need no inference:

  1. where the stale value was written
  2. where the DEL that should have superseded it went
  3. where the write that DID supersede it went
  4. where the stale read was served

donor (8000/8001/8002) vs recipient (8003) in topology_5replica.yml.
"""
import collections
import json
import sys


def crc16(data):
    poly, crc = 0x1021, 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            crc = ((crc << 1) ^ poly) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
    return crc


def side(src):
    if not src:
        return "?"
    return {"8003": "recip", "8000": "donor", "8001": "donor", "8002": "donor"}.get(
        src.rsplit(":", 1)[-1], "?")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    by_key = collections.defaultdict(list)
    wsrc = 0
    for line in open(sys.argv[1]):
        line = line.strip()
        if not line:
            continue
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if r["op"] in ("set", "del") and r.get("src"):
            wsrc += 1
        by_key[r["key"]].append(r)

    if wsrc == 0:
        print("NO src ON WRITES in this history -- it predates the write probe.")
        print("Rebuild the client and rerun; reads-only cannot answer this.")
        return 2

    del_side = collections.Counter()
    sup_side = collections.Counter()
    read_side = collections.Counter()
    shown = 0

    for key, ops in by_key.items():
        ops.sort(key=lambda r: r["inv"])
        sets = {r["arg"]: (r["inv"], r["ret"], r.get("src"))
                for r in ops if r["op"] == "set" and r["status"] == "ok" and r["arg"]}
        gets = [r for r in ops if r["op"] == "get" and r["status"] == "ok"]
        newest = None
        for g in sorted(gets, key=lambda r: r["inv"]):
            v = g["out"]
            if not (v and v in sets):
                continue
            if newest and sets[v][1] < sets[newest][0]:
                lo, hi = sets[v][1], g["inv"]
                between = [r for r in ops
                           if lo <= r["inv"] <= hi and r["op"] in ("set", "del")
                           and r["status"] == "ok"]
                dels = [r for r in between if r["op"] == "del"]
                for d in dels:
                    del_side[side(d.get("src"))] += 1
                sup_side[side(sets[newest][2])] += 1
                read_side[side(g.get("src"))] += 1
                if shown < 3:
                    shown += 1
                    print("\n=== %s (slot %d) ===" % (key, crc16(key.encode()) % 16384))
                    print("  stale value %-10s written at %7.3f on %-20s [%s]"
                          % (v, sets[v][0] / 1e9, sets[v][2] or "-", side(sets[v][2])))
                    for r in between:
                        print("  %-4s %-10s at %7.3f on %-20s [%s]"
                              % (r["op"], r["arg"] or "-", r["inv"] / 1e9,
                                 r.get("src") or "-", side(r.get("src"))))
                    print("  STALE READ   %-10s at %7.3f from %-20s [%s]  path=%s"
                          % (v, g["inv"] / 1e9, g.get("src") or "-",
                             side(g.get("src")), g.get("path") or "-"))
            if newest is None or sets[v][0] > sets[newest][0]:
                newest = v

    print("\n--- ROUTING OF THE OPS AROUND EACH STALE READ ---")
    print("  DEL went to            : %s" % dict(del_side))
    print("  superseding SET went to: %s" % dict(sup_side))
    print("  stale read served by   : %s" % dict(read_side))
    print("\nIf DEL went to the recipient, the server admitted it on an unmerged slot")
    print("and left no tombstone. If it went to the donor, the recipient never saw it")
    print("and the gate theory is dead -- the donor deleted it, so its copy should not")
    print("have been able to answer with an old value at all.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
