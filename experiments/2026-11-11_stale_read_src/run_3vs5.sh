#!/usr/bin/env bash
# 3 replicas vs 5 replicas, HEALTHY (no fault), with the per-read source probe.
#
# Reruns the 2026-11-11_healthy_3vs5 comparison on the instrumented client, so that
# this time each non-linearizable read names the node that served it ("src" in
# history.jsonl). See README.md for what the first comparison established.
#
#   REP3  default topology.yml          sg4 = redis3,4,5 on port 8000   (expect PASS)
#   REP5  topology_5replica.yml         sg4 = redis3,4,5,0,1 port 8003  (expect FAIL)
#
# One variable: the width of sg4. Same hosts, same inventory, same workload.
#
# Run ON THE CONTROLLER (redis0):   ./run_3vs5.sh
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS="${ROUNDS:-4}"
export SCALEOUT_MODE="${SCALEOUT_MODE:-pairwise}"
export CHUNK_SLOTS="${CHUNK_SLOTS:-171}"
export ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-500}"
export PROFILE="${PROFILE:-quick}"
export WORKLOAD="${WORKLOAD:-workloada_lin_quick_uniform}"
export YCSB_THREADS="${YCSB_THREADS:-400}"
export REPS="${REPS:-2}"

STAMP=$(date -u +%Y%m%d_%H%M%S)
BASE_EXTRA="${SCALEOUT_EXTRA_ARGS:-} -e raft_election_timeout=$ELECTION_TIMEOUT_MS"

# 5-replica preconnect: env.sh:131 hardcodes 10.10.1.{4,5,6}:{8000,8001,8002}, which under
# topology_5replica.yml names no sg4 endpoint (sg4 is on 8003) and three that do not exist
# (redis3/4/5 run nothing on 8000). Connection warming only, but the dip it causes lands in
# the window being measured. The 3-replica arm keeps env.sh's list, which is correct there.
#   redis0=10.10.1.1 redis1=10.10.1.2 redis2=10.10.1.3
#   redis3=10.10.1.4 redis4=10.10.1.5 redis5=10.10.1.6
PRE5=10.10.1.4:8003,10.10.1.5:8003,10.10.1.6:8003,10.10.1.1:8003,10.10.1.2:8003
PRE5=$PRE5,10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8001
PRE5=$PRE5,10.10.1.6:8002,10.10.1.4:8002,10.10.1.5:8002

sudo rm -rf "$here/data"; sudo mkdir -p "$here/data"

run_arm() {
  local arm="$1" extra="$2"
  export OUT_ROOT="/tmp/lincheck/${arm}_$STAMP"
  export SCALEOUT_EXTRA_ARGS="$extra"
  echo
  echo "############################################################"
  echo "# ARM $arm   OUT_ROOT=$OUT_ROOT   REPS=$REPS"
  echo "############################################################"
  "$SC/run_all.sh" HEALTHY
  local i=0 lin
  for lin in $(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | tac); do
    i=$((i + 1))
    sudo mkdir -p "$here/data/$arm/run$i"
    sudo cp -r "$lin" "$here/data/$arm/run$i/lincheck"
  done
  [ -f "$OUT_ROOT/summary.txt" ] && sudo cp "$OUT_ROOT/summary.txt" "$here/data/$arm/summary.txt"
}

run_arm REP3 "$BASE_EXTRA"
run_arm REP5 "$BASE_EXTRA -e @$SC/topology_5replica.yml -e ycsb_preconnect=$PRE5"

echo
echo "================= SUMMARY ================="
for arm in REP3 REP5; do
  echo "--- $arm ---"
  cat "$here/data/$arm/summary.txt" 2>/dev/null || echo "(no summary)"
done

echo
echo "================= WHO SERVED THE STALE VALUE ================="
for arm in REP3 REP5; do
  for d in "$here"/data/$arm/run*/; do
    h="$d/lincheck/history.jsonl"
    [ -f "$h" ] || continue
    echo
    echo "--- $arm $(basename "$d") ---"
    python3 "$here/analyze_src.py" "$h"
  done
done
