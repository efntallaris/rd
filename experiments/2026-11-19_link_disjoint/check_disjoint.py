#!/usr/bin/env python3
"""Verify a scale-out topology is link-disjoint: no NIC carries two concurrent
transfers in the same direction.

Model (from scaleout_pairs.py migrate_pairwise and REPRODUCE.md section 5):
  * per pair and round, the donor LEADER sends an RDMA copy to the recipient leader,
    then the recipient chain relays store-and-forward L -> F1 -> F2 -> ...
  * a round commits once a majority of the recipient holds the batch; with n replicas
    the majority is n//2+1, so the chain hops past that replica are "tail" hops that
    are still in flight when the next transfer starts.
  * --mode pairwise is pair-major: every round of pair A, then B, then C. So the
    concurrency windows are (a) a pair's own round i tail + round i+1 head, and
    (b) a pair's last tail + the next pair's head.

A window is a set of directed links (src_host, dst_host). It is link-disjoint when no
host appears twice as a sender and no host appears twice as a receiver. Full duplex is
assumed: sending and receiving at once on one NIC is fine, which is what section 5's
"same direction on one NIC" wording implies.

Usage: check_disjoint.py <topology.yml> [...]
Exit 0 if every window in every file is clean, 1 otherwise.
"""
import sys, yaml

def hosts_of(g):
    return [n["host"] for n in sorted(g["nodes"], key=lambda n: n["raft_id"])]

def analyse(path):
    doc = yaml.safe_load(open(path))
    groups = {g["id"]: g for g in doc["redisraft_shardgroups"]}
    pairs = []
    for g in doc["redisraft_shardgroups"]:
        if g.get("role") == "donor" and g.get("recipient"):
            rec = groups[g["recipient"]]
            pairs.append((g["id"], rec["id"], hosts_of(g)[0], hosts_of(rec)))
    print("== %s" % path)
    for dn, rn, dl, ch in pairs:
        n = len(ch)
        print("   %s -> %s  donor %s  chain %s  (majority %d/%d)"
              % (dn, rn, dl, " -> ".join(ch), n // 2 + 1, n))

    def head(p):
        """Links of a round up to and including the committing hop."""
        dn, rn, dl, ch = p
        maj = len(ch) // 2 + 1
        return [(dl, ch[0])] + [(ch[i], ch[i + 1]) for i in range(maj - 1)]

    def tail(p):
        """Hops past the majority: still running when the next transfer starts."""
        dn, rn, dl, ch = p
        maj = len(ch) // 2 + 1
        return [(ch[i], ch[i + 1]) for i in range(maj - 1, len(ch) - 1)]

    windows = []
    for i, p in enumerate(pairs):
        windows.append(("%s round i tail + round i+1 head" % p[0], tail(p) + head(p)))
        if i + 1 < len(pairs):
            q = pairs[i + 1]
            windows.append(("%s tail -> %s head" % (p[0], q[0]), tail(p) + head(q)))

    ok = True
    for name, links in windows:
        tx, rx = [l[0] for l in links], [l[1] for l in links]
        dup_tx = {h for h in tx if tx.count(h) > 1}
        dup_rx = {h for h in rx if rx.count(h) > 1}
        same = {l for l in links if links.count(l) > 1}
        bad = dup_tx or dup_rx or same
        print("   [%s] %-42s %s" % ("FAIL" if bad else "ok", name,
              " ".join("%s->%s" % l for l in links)))
        if bad:
            ok = False
            if same:   print("          same directed link twice: %s" % ", ".join("%s->%s" % l for l in sorted(same)))
            if dup_tx: print("          host sends twice at once: %s" % ", ".join(sorted(dup_tx)))
            if dup_rx: print("          host recvs twice at once: %s" % ", ".join(sorted(dup_rx)))
    print("   => %s\n" % ("LINK-DISJOINT" if ok else "HAS COLLISIONS"))
    return ok

if __name__ == "__main__":
    res = [analyse(p) for p in sys.argv[1:]]
    sys.exit(0 if all(res) else 1)
