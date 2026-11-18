#!/usr/bin/env python3
"""Attribute every non-linearizable read to the node that served it.

usage: analyze_src.py <history.jsonl> [topology.yml]

Needs the "src" field that LinHistoryClient writes since 2026-11-11 (the node
whose reply supplied the value). An older history has no src and this says so.

The question it answers: when a read returns a value older than one already
observed, did that value come from the DONOR's frozen copy or from the
RECIPIENT? The 5-replica HEALTHY failure (30/200 keys) is consistent with both,
and the two point at different fixes:

  donor      -> reads kept going to the old owner after writes moved on
  recipient  -> sg4 served a range it had not received yet (it advertises
                0:2729 from cluster creation)

A stale read here is a GET whose value was already superseded by a value an
EARLIER get had returned -- a witness that needs no model checker: value v was
written and fully returned before value w's write even began, yet a read that
started after w was observed still returned v.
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


def slot_of(key):
    return crc16(key.encode()) % 16384


def classify(src):
    """donor | recipient | ? from the endpoint. sg4 (the 5-wide recipient) is on
    port 8003 in topology_5replica.yml; donors sg1/sg2/sg3 are 8000/8001/8002.
    Port 8000 is also sg4's port in the 3-replica baseline, where sg4 lives on
    redis3/4/5 -- so fall back to naming the raw endpoint rather than guessing."""
    if not src:
        return "?"
    port = src.rsplit(":", 1)[-1]
    return {"8003": "recipient", "8000": "donor", "8001": "donor", "8002": "donor"}.get(port, "?")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    path = sys.argv[1]

    by_key = collections.defaultdict(list)
    have_src = False
    for line in open(path):
        line = line.strip()
        if not line:
            continue
        try:
            r = json.loads(line)
        except ValueError:
            continue
        if "src" in r and r["src"]:
            have_src = True
        by_key[r["key"]].append(r)

    if not have_src:
        print("NO src FIELD in %s" % path)
        print("This history predates the probe. Rebuild the client (setup_cluster.sh")
        print("picks it up from the ycsb_client hash) and rerun.")
        return 2

    rows = []
    src_counts = collections.Counter()
    side_counts = collections.Counter()
    ok_side = collections.Counter()
    path_counts = collections.Counter()
    ok_path = collections.Counter()

    for key, ops in by_key.items():
        sets = {r["arg"]: (r["inv"], r["ret"])
                for r in ops if r["op"] == "set" and r["status"] == "ok" and r["arg"]}
        gets = sorted((r for r in ops if r["op"] == "get" and r["status"] == "ok"),
                      key=lambda r: r["inv"])
        newest = None
        for g in gets:
            v = g["out"]
            if not v or v not in sets:
                continue
            if newest and sets[v][1] < sets[newest][0]:
                # v was fully written before `newest` began, yet is returned later
                side = classify(g.get("src"))
                rows.append((g["inv"] / 1e9, key, slot_of(key), v,
                             g.get("src") or "-", side,
                             (g["inv"] - sets[v][1]) / 1e9,
                             g.get("path") or "-"))
                src_counts[g.get("src") or "-"] += 1
                side_counts[side] += 1
                path_counts[g.get("path") or "-"] += 1
            else:
                ok_path[g.get("path") or "-"] += 1
                ok_side[classify(g.get("src"))] += 1
            if newest is None or sets[v][0] > sets[newest][0]:
                newest = v

    if not rows:
        print("No stale reads found in %s" % path)
        print("(clean run, or the violations are of a kind this witness does not catch --")
        print(" cross-check against lincheck's own VERDICT)")
        return 0

    rows.sort()
    print("STALE READS: %d  across %d keys\n" % (len(rows), len({r[1] for r in rows})))
    print("%-9s %-14s %-6s %-12s %-22s %-10s %7s  %s"
          % ("t(s)", "key", "slot", "stale value", "served by", "side", "age(s)", "path"))
    for t, key, slot, val, src, side, age, path in rows:
        print("%-9.3f %-14s %-6d %-12s %-22s %-10s %7.2f  %s"
              % (t, key, slot, val, src, side, age, path))

    print("\n--- WHICH READ-PATH BRANCH SERVED IT ---")
    for path, n in path_counts.most_common():
        print("  %-28s %4d" % (path, n))
    print("\n  same branches on CORRECT reads, for comparison:")
    for path, n in ok_path.most_common(8):
        print("  %-28s %4d" % (path, n))

    print("\n--- WHO SERVED THE STALE VALUE ---")
    for src, n in src_counts.most_common():
        print("  %-24s %4d  (%s)" % (src, n, classify(src)))
    print("\n  by side: %s" % dict(side_counts))
    print("  correct reads by side, for comparison: %s" % dict(ok_side))

    print("\n--- VERDICT ---")
    tot = sum(side_counts.values())
    for side, label in (("donor", "the DONOR's frozen copy: reads kept going to the old owner\n"
                                  "    after writes moved on -> fix the read/write handover, not sg4's range"),
                        ("recipient", "the RECIPIENT: sg4 served a range it had not received yet\n"
                                      "    -> fix #1, stop advertising unreceived slots (grow the range per batch)")):
        n = side_counts.get(side, 0)
        if n:
            print("  %3d/%d (%.0f%%) from %s" % (n, tot, 100.0 * n / tot, label))
    if side_counts.get("?"):
        print("  %d could not be classified (unexpected port) -- see the endpoint list above"
              % side_counts["?"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
