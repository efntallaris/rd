#!/usr/bin/env bash
# The whole 2x2x2 in one table: {3 replicas, no replication} x {50/50, 95/5} x
# {quorum reads, local reads}, plus the leader-alone placement arm.
# Every cell comes from before_after.py, so one parser produces every number.
set -uo pipefail
HERE=$(cd "$(dirname "$0")/.." && pwd)
H=/users/entall/rd/experiments/2026-11-24_hdr_percentiles
P3=/users/entall/rd/experiments/2026-11-19_link_disjoint/crash_deep/HEALTHY/exp
PN=/users/entall/rd/experiments/2026-11-24_no_replication/norepl_deep/HEALTHY/exp
row() {
  printf "%-22s %-7s %-6s %-4s " "$1" "$2" "$3" "$4"
  if [ -d "$5" ]; then
    python3 -I "$HERE/scripts/before_after.py" "$5" \
      | awk '/^THROUGHPUT/{t=$8;a=$13;m=$16} /^MEAN LATENCY/{l=$8} END{printf "%7.1f %7.1f  %5.2f  %5.2f\n", t, a, l, m}'
  else echo "   (missing)"; fi
}
printf "%-22s %-7s %-6s %-4s %7s %7s  %5s  %5s\n" "run" "topology" "mix" "QR" "before" "after" "ms" "mig s"
echo "--- replication comparison as published (quorum reads ON) ---"
row "crash_deep"  3rep   50/50 yes "$P3"
row "norepl_deep" norepl 50/50 yes "$PN"
row "hdr R3"      3rep   50/50 yes "$H/data/R3/exp"
row "hdr NR"      norepl 50/50 yes "$H/data/NR/exp"
row "hdr R3 95/5" 3rep   95/5  yes "$H/data_95_5/R3/exp"
row "hdr NR 95/5" norepl 95/5  yes "$H/data_95_5/NR/exp"
echo "--- placement: donor followers OFF the client-facing hosts (quorum reads ON) ---"
row "L50"         lalone 50/50 yes "$HERE/data/L50/exp"
row "L95"         lalone 95/5  yes "$HERE/data/L95/exp"
echo "--- local reads (QUORUM_READS_LIST=no) ---"
row "Q50"         3rep   50/50 no  "$HERE/data/Q50/exp"
row "Q95"         3rep   95/5  no  "$HERE/data/Q95/exp"
row "N50"         norepl 50/50 no  "$HERE/data/N50/exp"
row "N95"         norepl 95/5  no  "$HERE/data/N95/exp"
