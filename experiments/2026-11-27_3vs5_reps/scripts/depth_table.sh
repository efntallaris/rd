#!/usr/bin/env bash
# Score every depth-sweep run: migration duration, lincheck verdict, how many same-host
# transfer overlaps, and the per-round async-hop series that shows whether the pipeline
# is slipping. Arms N* are the 3-node chain, W* the all-5 chain; the digit is --depth.
set -uo pipefail
HERE=$(cd "$(dirname "$0")/.." && pwd); cd "$HERE"
T=/users/entall/rd/experiments/tools/scaleout
AR=/users/entall/rd/experiments/2026-11-19_link_disjoint/add_recv_durable.py
printf "%-4s %-6s %-5s %7s %6s %7s  %s\n" "arm" "chain" "depth" "mean s" "verdict" "overlap" "async hop per round (sg4)"
for arm in N1 N2 N3 N4 W1 W2 W3 W4; do
  [ -d "data/${arm}_r1" ] || continue
  topo=topology_spread3.yml; chain="3-node"
  case $arm in W*) topo=topology_spread5_all.yml; chain="all-5";; esac
  d=${arm#?}
  # mean + verdict over whatever reps exist
  vals=""; verd="PASS"
  for r in 1 2 3; do
    f="data/${arm}_r${r}/arm.txt"; [ -f "$f" ] || continue
    v=$(grep -aoE 'COLD-EXCLUDED[^[]*:[[:space:]]*[0-9.]+s' "$f" | grep -oE '[0-9.]+s' | grep -oE '[0-9.]+' | head -1)
    [ -n "$v" ] && vals="$vals $v"
    grep -aq "OVERALL: PASS" "$f" || verd="FAIL"
  done
  mean=$(echo $vals | tr ' ' '\n' | awk '{s+=$1;n++} END{if(n)printf "%.2f",s/n}')
  # per-group jsons for the representative rep, then overlap + async series
  tag="${arm}_r1"
  if [ ! -f "bd/${tag}_sg4.json" ]; then
    python3 "$T/recovery_breakdown.py" HEALTHY "data/$tag/lincheck" "data/$tag/exp" \
        "bd/$tag.png" >"bd/$tag.table.txt" 2>&1
    for g in sg4 sg5 sg6; do
      cp "bd/$tag.json" "bd/${tag}_${g}.json" 2>/dev/null
      python3 -I "$AR" "data/$tag" "$g" "bd/${tag}_${g}.json" >/dev/null 2>&1
    done
  fi
  ov=$(python3 -I scripts/tx_overlap.py "$tag" "$topo" 2>/dev/null | tail -1 | grep -oE '[0-9]+ overlapping' | grep -oE '[0-9]+')
  asy=$(python3 - "$tag" <<'PY'
import json, sys
try:
    d = json.load(open("bd/%s_sg4.json" % sys.argv[1]))
    rs = [r for r in d["rounds"] if r["pair"] == "A"]; rec = d["recv"]; out = []
    for k, r in enumerate(rs):
        v = sorted((x[k], h) for h, x in rec.items() if k < len(x))
        f = len(v) // 2
        out.append(v[-1][0] - v[f-1][0])
    print("  ".join("%.2f" % x for x in out))
except Exception:
    print("-")
PY
)
  printf "%-4s %-6s %-5s %7s %6s %7s  %s\n" "$arm" "$chain" "$d" "${mean:--}" "$verd" "${ov:--}" "$asy"
done
