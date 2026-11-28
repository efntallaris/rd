#!/usr/bin/env bash
# Figures for the NO-REPLICATION run (2026-11-24): the same eight layouts as the
# 3-replica deep set, plus the YCSB panel, the CSVs, and the side-by-side that is the
# whole point -- 3 replicas against 1 node per group.
#
#   ./build_figs_norepl.sh            everything
#   ./build_figs_norepl.sh extract    logs -> bd/*.json
#   ./build_figs_norepl.sh csv        logs -> csv/*.csv
#   ./build_figs_norepl.sh render     bd/*.json -> figures/
#
# SHOW_CHAIN=0 on every paper_recovery.py call: with one node per shardgroup there is no
# F1 and no F2, so the "Chain replication" and "Async chain replication" lanes have
# nothing to draw and an EMPTY lane reads as missing data rather than as an absent phase.
# The comparison figure keeps all four lanes on purpose -- the two that are blank on the
# right are exactly what replication costs.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
T=/users/entall/rd/experiments/tools/scaleout
GRID=/users/entall/rd/experiments/2026-10-02_scaleout_3_to_6/plot_scaleout_ycsb.py
AR=/users/entall/rd/experiments/2026-11-19_link_disjoint/add_recv_durable.py
CSVP=/users/entall/rd/experiments/2026-11-24_no_replication/scripts/ycsb_csv.py
# The 3-replica deep HEALTHY run this is measured against (2026-11-20, same placement,
# same rounds, same chunk size, same workload, same deep schedule at depth 2).
BASE=/users/entall/rd/experiments/2026-11-19_link_disjoint
WHAT="${1:-all}"
export CMU_DIR=/users/entall/rd/experiments/tools/fonts/cmu   # Computer Modern, as in every other set
D="$HERE/norepl_deep"; J="$HERE/bd"; F="$HERE/figures"
mkdir -p "$J" "$F"/{wide_with_ycsb,wide_phases_only,column_with_ycsb,column_phases_only,other} "$HERE/csv"

if [ "$WHAT" = all ] || [ "$WHAT" = extract ]; then
  echo "== extracting phase data =="
  printf '  %-10s ' "norepl"
  python3 "$T/recovery_breakdown.py" HEALTHY "$D/HEALTHY/lincheck" "$D/HEALTHY/exp" "$J/NR_HEALTHY.png" \
      > "$J/NR_HEALTHY.table.txt" 2>&1 || { echo "FAILED"; exit 1; }
  python3 -I "$AR" "$D/HEALTHY" sg4 "$J/NR_HEALTHY.json" >/dev/null 2>&1 || echo -n "(no recv/durable) "
  echo ok
  # The 3-replica baseline, re-extracted here so both JSONs come from the same code.
  printf '  %-10s ' "3rep"
  python3 "$T/recovery_breakdown.py" HEALTHY "$BASE/crash_deep/HEALTHY/lincheck" "$BASE/crash_deep/HEALTHY/exp" \
      "$J/R3_HEALTHY.png" > "$J/R3_HEALTHY.table.txt" 2>&1 || { echo "FAILED"; exit 1; }
  python3 -I "$AR" "$BASE/crash_deep/HEALTHY" sg4 "$J/R3_HEALTHY.json" >/dev/null 2>&1 || echo -n "(no recv/durable) "
  echo ok
fi

if [ "$WHAT" = all ] || [ "$WHAT" = csv ]; then
  echo "== YCSB numbers as CSV =="
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  mkdir -p "$tmp/HEALTHY"
  ln -s "$D/HEALTHY/exp" "$tmp/HEALTHY/exp"; ln -s "$D/HEALTHY/lincheck" "$tmp/HEALTHY/lincheck"
  python3 -I "$CSVP" "$tmp" "$HERE/csv" | sed 's/^/  /'
fi

if [ "$WHAT" = all ] || [ "$WHAT" = render ]; then
  echo "== rendering =="
  # SHOW_IDXREP=0 everywhere. The 3-replica set ships each layout twice, with and without
  # the per-replica "Replica index update" row; here that row can only ever hold the LEADER's
  # own index update, which the "Index update" row above it already shows. Drawing it would
  # label the leader a replica and repeat the same four ticks, so there is one version of
  # each layout, not two.
  for e in pdf svg png; do
    SHOW_REC=0 SHOW_CHAIN=0 SHOW_IDXREP=0           python3 "$T/paper_recovery.py" "$J/NR_HEALTHY.json" "$F/wide_with_ycsb/HEALTHY.$e"     6.9  >/dev/null
    SHOW_REC=0 SHOW_CHAIN=0 SHOW_IDXREP=0 SHOW_YCSB=0 python3 "$T/paper_recovery.py" "$J/NR_HEALTHY.json" "$F/wide_phases_only/HEALTHY.$e"   6.9  >/dev/null
    SHOW_REC=0 SHOW_CHAIN=0 SHOW_IDXREP=0           python3 "$T/paper_recovery.py" "$J/NR_HEALTHY.json" "$F/column_with_ycsb/HEALTHY.$e"   3.33 >/dev/null
    SHOW_REC=0 SHOW_CHAIN=0 SHOW_IDXREP=0 SHOW_YCSB=0 python3 "$T/paper_recovery.py" "$J/NR_HEALTHY.json" "$F/column_phases_only/HEALTHY.$e" 3.33 >/dev/null
  done
  echo "  four layouts"
  # YCSB panel. BLOCK_MIB relabels the MEASURED 25 GbE volume onto a nominal 100 Gbit
  # link, with exactly the factor the 50/50 and 95/5 grids use, so the three are
  # comparable. Extrapolated, not measured; BLOCK_MIB=2 gives the measured numbers.
  tmp2=$(mktemp -d); lin=$(mktemp -d); trap 'rm -rf "$tmp2" "$lin"' EXIT
  ln -s "$D/HEALTHY/exp" "$tmp2/HEALTHY"
  n=$(basename "$(ls -1dt /tmp/lincheck/norepl_deep/HEALTHY_q*_* 2>/dev/null | head -1)" 2>/dev/null)
  [ -n "$n" ] && ln -s "$D/HEALTHY/lincheck" "$lin/$n"
  # The 4th argument puts it in single-column mode (3.33 in, inline legends); without it
  # the script lays out a 3-wide grid and one panel leaves two thirds of the page blank.
  for e in pdf svg png; do
    BLOCK_MIB=9.700638 python3 "$GRID" "$tmp2" "$lin" "$F/other/ycsb_norepl_100g.$e" HEALTHY >/dev/null
  done
  echo "  ycsb_norepl_100g"
  # The comparison. All four lanes on purpose: the two blank ones on the right are the
  # phases replication adds.
  if [ -f "$J/R3_HEALTHY.json" ]; then
    for e in pdf svg png; do
      TITLE_A="3 replicas (Raft chain)" TITLE_B="no replication (1 node per group)" \
      ROW_H=0.26 FS=8 FS_SM=6.5 LEG_NCOL=3 SHOW_HANDOVER=0 \
        python3 "$T/paper_3vs5_breakdown.py" "$J/R3_HEALTHY.json" "$J/NR_HEALTHY.json" \
          "$F/other/norepl_vs_3rep_column.$e" A 3.33 >/dev/null
      # ROW_H: the script's wide default (1.75 in per row) makes a 4-row block over a foot
      # tall here, and at that height the in-bar "0.51 s" labels sat right on the dashed
      # commit lines. 0.55 keeps every label clear of them.
      TITLE_A="3 replicas (Raft chain)" TITLE_B="no replication (1 node per group)" \
      ROW_H=0.55 FS=9 FS_SM=7.5 SHOW_HANDOVER=0 \
        python3 "$T/paper_3vs5_breakdown.py" "$J/R3_HEALTHY.json" "$J/NR_HEALTHY.json" \
          "$F/other/norepl_vs_3rep_wide.$e" A 6.9 >/dev/null
    done
    echo "  norepl_vs_3rep"
    # Client-visible throughput and latency of the two runs on one axis, each shifted so t=0
    # is ITS OWN migration start. tput_compare.py prints the before / dip / after bands it
    # draws; it deliberately reports no "during" MEAN, because throughput ramps across the
    # window and the two runs hold a different number of samples in it.
    for w in 3.33 6.9; do
      n=column; [ "$w" = 6.9 ] && n=wide
      python3 "$HERE/scripts/tput_compare.py" "$F/other/tput_compare_$n.png" \
        "3 replicas" "$BASE/crash_deep/HEALTHY/exp" \
        "No replication" "$D/HEALTHY/exp" "$w" | sed 's/^/    /'
    done
    echo "  tput_compare"
  fi
fi
echo; echo "done -- figures in $F"
