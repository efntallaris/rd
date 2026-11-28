#!/usr/bin/env bash
# Phase breakdown, pairwise and deep, from the 2026-11-27 reps.
#
# The breakdown is per RUN (it reads one run's node logs), not poolable across reps the way
# paper_3vs5.py pools its bars. So each arm is represented by the rep whose COLD-EXCLUDED
# duration is nearest that arm's three-rep mean -- the median run, not the first one:
#   S3 8.56 8.53 8.51 -> mean 8.533 -> r2      D3 7.07 7.03 7.02 -> mean 7.040 -> r2
#   S5 10.62 10.75 10.63 -> mean 10.667 -> r3  D5 7.75 7.79 7.68 -> mean 7.740 -> r1
# Every rep's table is still produced under bd/, so the spread is checkable.
#
# recovery_breakdown.py does not write `recv`/`durable`; add_recv_durable.py supplies them.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
T=/users/entall/rd/experiments/tools/scaleout
AR=/users/entall/rd/experiments/2026-11-19_link_disjoint/add_recv_durable.py
export CMU_DIR=/users/entall/rd/experiments/tools/fonts/cmu
mkdir -p "$HERE/bd" "$HERE/figs/breakdown"

mkjson() {   # mkjson <tag> <run_dir>
  local tag="$1" dir="$2"
  [ -d "$dir/lincheck" ] && [ -d "$dir/exp" ] || { echo "  skip $tag (no data)"; return 1; }
  python3 "$T/recovery_breakdown.py" HEALTHY "$dir/lincheck" "$dir/exp" "$HERE/bd/$tag.png" \
      > "$HERE/bd/$tag.table.txt" 2>&1 || { echo "  !! $tag breakdown failed"; return 1; }
  python3 -I "$AR" "$dir" sg4 "$HERE/bd/$tag.json" >/dev/null 2>&1 \
      || echo "  (warn) $tag: recv/durable not added"
  echo "  ok $tag"
}

pair() {     # pair <out> <jsonA> <titleA> <jsonB> <titleB> [width]
  local out="$1" ja="$2" ta="$3" jb="$4" tb="$5" w="${6:-3.33}"
  [ -f "$HERE/bd/$ja.json" ] && [ -f "$HERE/bd/$jb.json" ] || { echo "  skip $out"; return; }
  for ext in pdf png svg; do
    TITLE_A="$ta" TITLE_B="$tb" PER_BLOCK_X="${PER_BLOCK_X:-}" \
      python3 "$T/paper_3vs5_breakdown.py" "$HERE/bd/$ja.json" "$HERE/bd/$jb.json" \
        "$HERE/figs/breakdown/$out.$ext" A "$w" 2>&1 | tail -1
  done
}

echo "== extracting phases =="
for t in ${TAGS:-S3_r2 S5_r3 D3_r2 D5_r1}; do mkjson "$t" "$HERE/data/$t"; done

echo "== figures =="
# Column tuning, same numbers build_figs_norepl.sh uses: the generator's default row
# height is sized for the wide layout and makes a 13.7 in tall block at 3.33 in.
# SHOW_HANDOVER=0 at column width too -- the dotted donor-NARROW line doubles the number
# of vertical rules in a third of the space.
( export ROW_H=0.26 FS=8 FS_SM=6.5 LEG_NCOL=3 SHOW_HANDOVER=0
  pair pairwise_3v5_column S3_r2 "pairwise — 3 replicas" S5_r3 "pairwise — 5 replicas"       3.33
  pair deep_3v5_column     D3_r2 "deep — 3 replicas"     D5_r1 "deep — 5 replicas (depth 3)" 3.33 )
( export ROW_H=0.55 FS=9 FS_SM=7.5
  pair pairwise_3v5_wide S3_r2 "pairwise — 3 replicas" S5_r3 "pairwise — 5 replicas"       6.9
  pair deep_3v5_wide     D3_r2 "deep — 3 replicas"     D5_r1 "deep — 5 replicas (depth 3)" 6.9 )
echo; ls -la "$HERE/figs/breakdown" | tail -n +4 | awk '{printf "  %-32s %6.1f KB\n",$9,$5/1024}'
