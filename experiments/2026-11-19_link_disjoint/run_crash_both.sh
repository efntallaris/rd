#!/usr/bin/env bash
# Crash suite under BOTH modes on the link-disjoint placement, with per-scenario data
# kept so the pairwise-vs-deep breakdown figures can be built (2026-11-19).
#
# Collection mirrors experiments/2026-11-07_crash_suite_commit_point/run.sh: the exp dir is
# scaleout3to6_crash_<scen lowercased>, or scaleout3to6_lin_healthy for HEALTHY, and the
# lincheck dir is the newest $OUT_ROOT/<SCEN>_q*_*. run_crash.sh kept only summary.txt,
# which is not enough for recovery_breakdown.py.
#
# Deep runs at depth 2 here: the crash scenarios use the 3-replica topology, and 3 replicas
# at depth 2 is where the per-pair cap stops binding (5 replicas need 3).
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6
SCENS="HEALTHY S1 S2 S5 S9 S10 S11 S12"

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"

PRE3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
PRE3=$PRE3,10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
PRE3=$PRE3,10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002

# wait for any campaign already running (one at a time)
for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[both] cluster free at $(date -u +%FT%TZ)"

for mode in ${MODES:-pairwise deep}; do
  dest="$HERE/crash_$mode"; mkdir -p "$dest"
  export SCALEOUT_MODE=$mode
  export OUT_ROOT=/tmp/lincheck/spread_crash_$mode
  DEPTH=""; [ "$mode" = deep ] && DEPTH=" -e scaleout_depth=2"
  export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=$ELECTION_TIMEOUT_MS -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3$DEPTH"
  echo; echo "################ CRASH SUITE: mode=$mode  $(date -u +%T) ################"
  "$SC/run_all.sh" $SCENS
  for s in $SCENS; do
    exp=scaleout3to6_crash_$(echo "$s" | tr 'A-Z' 'a-z'); [ "$s" = HEALTHY ] && exp=scaleout3to6_lin_healthy
    lin=$(ls -1dt "$OUT_ROOT"/${s}_q*_* 2>/dev/null | head -1)
    sudo rm -rf "$dest/$s"; sudo mkdir -p "$dest/$s"
    [ -d "/tmp/experiments/$exp" ] && sudo cp -r "/tmp/experiments/$exp" "$dest/$s/exp"
    [ -n "$lin" ] && sudo cp -r "$lin" "$dest/$s/lincheck"
    sudo chown -R "$(id -un):$(id -gn)" "$dest/$s"
  done
  cp "$OUT_ROOT/summary.txt" "$dest/summary.txt" 2>/dev/null
  echo "---- $mode summary ----"; cat "$dest/summary.txt" 2>/dev/null
done
echo; echo "[both] finished $(date -u +%FT%TZ)"
