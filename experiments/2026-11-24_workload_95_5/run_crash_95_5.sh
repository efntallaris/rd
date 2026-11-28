#!/usr/bin/env bash
# The deep crash suite again, on a 95/5 read/update workload (2026-11-24).
#
# Identical in every respect to experiments/2026-11-19_link_disjoint/run_crash_both.sh
# except two things:
#   WORKLOAD   workloadb_lin_quick_uniform -- the 50/50 file with readproportion 0.95 and
#              updateproportion 0.05, everything else (300k records, 90 s cap, uniform
#              distribution, 400 threads) left alone, so the mix is the only variable
#   SCENS      S9 dropped: it is not in the figure set
#
# Deep only. The committed figures are the deep suite, and a 95/5 run is only comparable
# to them if it uses the same schedule. Deep was unsafe until the 2026-11-20 NARROW fixes
# (2 of 8 crash scenarios passed); it has passed 8/8 since.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6
SCENS="HEALTHY S1 S2 S5 S10 S11 S12"

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloadb_lin_quick_uniform YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"

PRE3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
PRE3=$PRE3,10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
PRE3=$PRE3,10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002

# one campaign at a time: wait out anything already running
for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[95/5] cluster free at $(date -u +%FT%TZ)"

for mode in ${MODES:-deep}; do
  dest="$HERE/crash_${mode}"; mkdir -p "$dest"
  export SCALEOUT_MODE=$mode
  export OUT_ROOT=/tmp/lincheck/spread_crash_${mode}_955
  DEPTH=""; [ "$mode" = deep ] && DEPTH=" -e scaleout_depth=2"
  export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=$ELECTION_TIMEOUT_MS -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3$DEPTH"
  echo; echo "########## 95/5 CRASH SUITE: mode=$mode  $(date -u +%T) ##########"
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
echo; echo "[95/5] crash suite finished $(date -u +%FT%TZ)"
