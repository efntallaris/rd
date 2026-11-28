#!/usr/bin/env bash
# The 3-vs-5 replica arms on the 95/5 workload (2026-11-24), for the 3-vs-5 figure.
# Mirrors experiments/2026-11-19_link_disjoint/run.sh with ARMS="D3 D5" NREP=1, changing
# only WORKLOAD. D3 runs at depth 2 and D5 at depth 3: at five replicas the chain is two
# hops longer, so depth 2 leaves the pipeline waiting on the commit it should overlap.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloadb_lin_quick_uniform YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini

SG4_3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
SG4_5=$SG4_3,10.10.1.9:8000,10.10.1.10:8000
SG5=10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
SG6=10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002
PRE3=$SG4_3,$SG5,$SG6
PRE5=$SG4_5,$SG5,$SG6
BASE="-e raft_election_timeout=$ELECTION_TIMEOUT_MS"

for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[95/5] cluster free at $(date -u +%FT%TZ)"

mkdir -p "$HERE/data"
for arm in D3 D5; do
  tag="${arm}_r1"; dest="$HERE/data/$tag"
  case "$arm" in
    D3) ARGS="$BASE -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3 -e scaleout_depth=2" ;;
    D5) ARGS="$BASE -e @$SC/topology_spread5.yml -e ycsb_preconnect=$PRE5 -e scaleout_depth=3" ;;
  esac
  export SCALEOUT_MODE=deep SCALEOUT_EXTRA_ARGS="$ARGS"
  export OUT_ROOT="/tmp/lincheck/spread_${tag}_955"
  RES=/tmp/experiments/scaleout3to6_lin_healthy
  sudo rm -rf "$RES"
  echo; echo "=================================================================="
  echo "[95/5] $tag  mode=deep  $(date -u +%T)"
  echo "=================================================================="
  "$SC/run_all.sh" HEALTHY; rc=$?
  rm -rf "$dest"; mkdir -p "$dest"
  lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
  [ -d "$RES" ] && sudo cp -r "$RES" "$dest/exp"
  [ -n "$lin" ] && sudo cp -r "$lin" "$dest/lincheck"
  sudo chown -R "$(id -un):$(id -gn)" "$dest"
  grep -o 'FULL[^|]*' "$dest/exp/migration_window.txt" 2>/dev/null | head -1
  echo "[95/5]   $tag rc=$rc"
done
echo; echo "[95/5] 3-vs-5 arms finished $(date -u +%FT%TZ)"
