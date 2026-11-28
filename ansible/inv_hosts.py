#!/usr/bin/env python3
"""Print the hosts of an inventory group, space separated.
   inv_hosts.py <inventory.ini> [group]      (default group: redis_nodes)
Resolves "[g:children]" one level deep, which is all these inventories use."""
import sys, re, os

def parse(path):
    groups, cur = {}, None
    for line in open(path):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        m = re.match(r"^\[([^\]]+)\]$", line)
        if m:
            cur = m.group(1); groups.setdefault(cur, []); continue
        if cur:
            groups[cur].append(line.split()[0])
    return groups

def hosts(groups, g, seen=None):
    seen = seen or set()
    if g in seen:
        return []
    seen.add(g)
    out = []
    if g + ":children" in groups:
        for child in groups[g + ":children"]:
            out += hosts(groups, child, seen)
    for h in groups.get(g, []):
        if h not in out:
            out.append(h)
    return out

if __name__ == "__main__":
    inv = sys.argv[1]
    if not os.path.isabs(inv):
        inv = os.path.join(os.path.dirname(os.path.abspath(__file__)), inv)
    g = sys.argv[2] if len(sys.argv) > 2 else "redis_nodes"
    print(" ".join(hosts(parse(inv), g)))
