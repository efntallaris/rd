#!/usr/bin/env bash
# Rebuild the nine pairwise-vs-deep breakdown figures (2026-11-19).
#
# Layout taken from the published page:
#   fig1  pairwise - 3 replicas   | pairwise - 5 replicas
#   fig2  deep - 3 replicas       | deep - 5 replicas (depth 3)
#   fig3..9  pairwise - SN        | deep - SN      for S1 S2 S5 S9 S10 S11 S12
#
# recovery_breakdown.py does not write `recv`/`durable`; add_recv_durable.py supplies them
# (REPRODUCE.md points at a folder that does not contain that snippet).
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
T=/users/entall/rd/experiments/tools/scaleout
export CMU_DIR=/users/entall/rd/experiments/tools/fonts/cmu
mkdir -p "$HERE/bd" "$HERE/figs9"

# json <label> <run_dir> <scenario-name-for-extractor>
mkjson() {
  local tag="$1" dir="$2" scen="$3"
  [ -d "$dir/lincheck" ] && [ -d "$dir/exp" ] || { echo "  skip $tag (no data in $dir)"; return 1; }
  python3 "$T/recovery_breakdown.py" "$scen" "$dir/lincheck" "$dir/exp" "$HERE/bd/$tag.png" \
      > "$HERE/bd/$tag.table.txt" 2>&1 || { echo "  !! $tag breakdown failed"; return 1; }
  python3 -I "$HERE/add_recv_durable.py" "$dir" sg4 "$HERE/bd/$tag.json" >/dev/null 2>&1 \
      || echo "  (warn) $tag: recv/durable not added"
  return 0
}

pair() {   # pair <out> <jsonA> <titleA> <jsonB> <titleB>
  local out="$1" ja="$2" ta="$3" jb="$4" tb="$5"
  [ -f "$HERE/bd/$ja.json" ] && [ -f "$HERE/bd/$jb.json" ] || { echo "  skip $out"; return; }
  for ext in png svg; do
    # PER_BLOCK_X: each panel its own x scale. Needed wherever the two panels differ
    # greatly in length -- a crash can stall deep for tens of seconds (S10), and on a
    # shared axis the other panel collapses until its bar labels overlap.
    TITLE_A="$ta" TITLE_B="$tb" PER_BLOCK_X="${PER_BLOCK_X:-}" python3 "$T/paper_3vs5_breakdown.py" \
      "$HERE/bd/$ja.json" "$HERE/bd/$jb.json" "$HERE/figs9/$out.$ext" 2>&1 | tail -1
  done
}

echo "== healthy arms =="
mkjson P3 "$HERE/data/S3_r1" HEALTHY
mkjson P5 "$HERE/data/S5_r1" HEALTHY
mkjson D3 "$HERE/data/D3_r1" HEALTHY
mkjson D5 "$HERE/data/D5_r1" HEALTHY
pair fig1_pairwise_3v5 P3 "pairwise — 3 replicas" P5 "pairwise — 5 replicas"
pair fig2_deep_3v5     D3 "deep — 3 replicas"     D5 "deep — 5 replicas (depth 3)"

echo "== crash scenarios =="
i=3
for s in S1 S2 S5 S9 S10 S11 S12; do
  mkjson "P_$s" "$HERE/crash_pairwise/$s" "$s"
  mkjson "D_$s" "$HERE/crash_deep/$s"     "$s"
  pair "fig${i}_${s}" "P_$s" "pairwise — $s" "D_$s" "deep — $s"
  i=$((i+1))
done
echo; echo "figures in $HERE/figs9:"; ls -la "$HERE/figs9" 2>/dev/null | tail -n +2 | awk '{printf "  %-34s %6.1f KB\n",$9,$5/1024}'
