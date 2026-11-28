#!/usr/bin/env bash
# 95/5 figures: the same set as the 50/50 deep crash suite, from this directory's runs.
#   ./build_figs_95_5.sh            everything
#   ./build_figs_95_5.sh extract    logs -> bd/*.json
#   ./build_figs_95_5.sh csv        logs -> csv/*.csv
#   ./build_figs_95_5.sh render     bd/*.json -> figures/
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
T=/users/entall/rd/experiments/tools/scaleout
GRID=/users/entall/rd/experiments/2026-10-02_scaleout_3_to_6/plot_scaleout_ycsb.py
AR=/users/entall/rd/experiments/2026-11-19_link_disjoint/add_recv_durable.py
CSVP=/tmp/claude-20002/-users-entall-rd/51305925-ec5f-4b0e-a0c5-2555047e8d22/scratchpad/artifact/deep_artifact/scripts/ycsb_csv.py
SCEN="HEALTHY S1 S2 S5 S10 S11 S12"
WHAT="${1:-all}"
export CMU_DIR=/users/entall/rd/experiments/tools/fonts/cmu    # Computer Modern, as in the 50/50 set
D="$HERE/crash_deep"; J="$HERE/bd"; F="$HERE/figures"
mkdir -p "$J" "$F"/{wide_with_ycsb,wide_with_ycsb_no_replica,wide_phases_only,wide_phases_only_no_replica,column_with_ycsb,column_with_ycsb_no_replica,column_phases_only,column_phases_only_no_replica,other} "$HERE/csv"

if [ "$WHAT" = all ] || [ "$WHAT" = extract ]; then
  echo "== extracting phase data =="
  for s in $SCEN; do
    printf '  %-8s ' "$s"
    python3 "$T/recovery_breakdown.py" "$s" "$D/$s/lincheck" "$D/$s/exp" "$J/F_$s.png" \
        > "$J/F_$s.table.txt" 2>&1 || { echo "FAILED"; continue; }
    python3 "$AR" "$D/$s" sg4 "$J/F_$s.json" >/dev/null 2>&1 || echo -n "(no recv/durable) "
    echo "ok"
  done
  for t in D3 D5; do
    [ -d "$HERE/data/${t}_r1/lincheck" ] || { echo "  $t: no run yet"; continue; }
    printf '  %-8s ' "$t"
    python3 "$T/recovery_breakdown.py" HEALTHY "$HERE/data/${t}_r1/lincheck" "$HERE/data/${t}_r1/exp" "$J/N_$t.png" \
        > "$J/N_$t.table.txt" 2>&1 || { echo "FAILED"; continue; }
    python3 "$AR" "$HERE/data/${t}_r1" sg4 "$J/N_$t.json" >/dev/null 2>&1 || echo -n "(no recv/durable) "
    echo "ok"
  done
fi

if [ "$WHAT" = all ] || [ "$WHAT" = csv ]; then
  echo "== YCSB numbers as CSV =="
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  for s in $SCEN; do mkdir -p "$tmp/$s"; ln -s "$D/$s/exp" "$tmp/$s/exp"; ln -s "$D/$s/lincheck" "$tmp/$s/lincheck"; done
  python3 "$CSVP" "$tmp" "$HERE/csv" | sed 's/^/  /'
fi

if [ "$WHAT" = all ] || [ "$WHAT" = render ]; then
  echo "== rendering =="
  for s in $SCEN; do
    for e in pdf svg png; do
      SHOW_REC=0                           python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/wide_with_ycsb/$s.$e"                6.9  >/dev/null
      SHOW_REC=0 SHOW_IDXREP=0             python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/wide_with_ycsb_no_replica/$s.$e"     6.9  >/dev/null
      SHOW_REC=0 SHOW_YCSB=0               python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/wide_phases_only/$s.$e"              6.9  >/dev/null
      SHOW_REC=0 SHOW_YCSB=0 SHOW_IDXREP=0 python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/wide_phases_only_no_replica/$s.$e"   6.9  >/dev/null
      SHOW_REC=0                           python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/column_with_ycsb/$s.$e"              3.33 >/dev/null
      SHOW_REC=0 SHOW_IDXREP=0             python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/column_with_ycsb_no_replica/$s.$e"   3.33 >/dev/null
      SHOW_REC=0 SHOW_YCSB=0               python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/column_phases_only/$s.$e"            3.33 >/dev/null
      SHOW_REC=0 SHOW_YCSB=0 SHOW_IDXREP=0 python3 "$T/paper_recovery.py" "$J/F_$s.json" "$F/column_phases_only_no_replica/$s.$e" 3.33 >/dev/null
    done
    echo "  $s"
  done
  # the grid. BLOCK_MIB relabels the measured 25 GbE volume to a 100 Gbit link, as in the
  # 50/50 figures -- extrapolated, not measured. BLOCK_MIB=2 gives the measured numbers.
  tmp2=$(mktemp -d); lin=$(mktemp -d); trap 'rm -rf "$tmp2" "$lin"' EXIT
  for s in $SCEN; do
    ln -s "$D/$s/exp" "$tmp2/$s"
    n=$(basename "$(ls -1dt /tmp/lincheck/spread_crash_deep_955/${s}_q*_* 2>/dev/null | head -1)" 2>/dev/null)
    [ -n "$n" ] && ln -s "$D/$s/lincheck" "$lin/$n"
  done
  for e in pdf svg png; do
    BLOCK_MIB=9.700638 python3 "$GRID" "$tmp2" "$lin" "$F/other/grid7_100g.$e" >/dev/null
  done
  echo "  grid7_100g"
  if [ -f "$J/N_D3.json" ] && [ -f "$J/N_D5.json" ]; then
    for e in pdf svg png; do
      ROW_H=0.26 FS=8 FS_SM=6.5 LEG_NCOL=3 SHOW_HANDOVER=0 \
        python3 "$T/paper_3vs5_breakdown.py" "$J/N_D3.json" "$J/N_D5.json" "$F/other/deep_3v5_column.$e" A 3.33 >/dev/null
    done
    echo "  deep_3v5_column"
  fi
fi
echo; echo "done -- figures in $F"
