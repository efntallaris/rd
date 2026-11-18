#!/usr/bin/env bash
# Deep pipelining: dispatch a pair's next round as soon as the previous one has
# finished COPYING (BACKPATCH), instead of waiting for it to commit.  (2026-11-18)
#
# WHY. With --mode pairwise the round period is copy + wait-for-majority: 0.68 s at
# three replicas, 1.23 s at five (experiments/2026-11-13_client_confound/bd). The copy
# is only 0.50 s of that. scaleout_pairs.py --mode deep overlaps the next copy with the
# current round's chain replication, so the period should fall to about max(copy, chain)
# -- ~1.05 s at five replicas, bounded by the chain, not eliminated.
#
# RISK being tested: two commit sessions open on one recipient at once (two
# MGN_RECP_TXN_START / tombstone ranges / WRITE_FLIPs). Depth is capped at 2 per pair.
# lincheck is the gate: if HEALTHY does not pass on both topologies, stop.
#
# ARMS (HEALTHY, no faults):
#   P3 / P5   pairwise (baseline, same settings as 2026-11-13_client_confound A / C)
#   D3 / D5   deep
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1

PRE5=10.10.1.4:8003,10.10.1.5:8003,10.10.1.6:8003,10.10.1.1:8003,10.10.1.2:8003
PRE5=$PRE5,10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8001
PRE5=$PRE5,10.10.1.6:8002,10.10.1.4:8002,10.10.1.5:8002
BASE="-e raft_election_timeout=$ELECTION_TIMEOUT_MS"
T5="-e @$SC/topology_5replica.yml"

arm_mode()  { case "$1" in D*) echo deep ;; *) echo pairwise ;; esac; }
arm_args()  { case "$1" in *3) echo "$BASE" ;; *5) echo "$BASE $T5 -e ycsb_preconnect=$PRE5" ;; esac; }

ARMS="${ARMS:-P3 P5 D3 D5}"
NREP=${NREP:-2}
mkdir -p "$HERE/data"
echo "[run] start $(date -u +%FT%TZ)  arms: $ARMS  reps=$NREP"

for rep in $(seq 1 "$NREP"); do
  for arm in $ARMS; do
    tag="${arm}_r${rep}"; dest="$HERE/data/$tag"
    [ -f "$dest/.done" ] && { echo "[run] skip $tag"; continue; }
    export SCALEOUT_MODE=$(arm_mode "$arm")
    export SCALEOUT_EXTRA_ARGS="$(arm_args "$arm")"
    export OUT_ROOT="/tmp/lincheck/deep_${tag}"
    RES=/tmp/experiments/scaleout3to6_lin_healthy
    sudo rm -rf "$RES"
    echo; echo "=================================================================="
    echo "[run] $tag  mode=$SCALEOUT_MODE  $(date -u +%T)"
    echo "=================================================================="
    "$SC/run_all.sh" HEALTHY; rc=$?
    rm -rf "$dest"; mkdir -p "$dest"
    lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
    [ -n "$lin" ] && cp -r "$lin" "$dest/lincheck" 2>/dev/null
    if [ -d "$RES" ]; then sudo cp -r "$RES" "$dest/exp"; sudo chown -R "$(id -un):$(id -gn)" "$dest";
    else echo "[run] WARNING: no ycsb/mpstat for $tag"; fi
    [ -d "$dest/exp" ] && python3 /users/entall/rd/experiments/tools/migration_window.py "$dest/exp" > "$dest/exp/migration_window.txt" 2>&1
    { echo "mode=$SCALEOUT_MODE rc=$rc"; echo "args=$SCALEOUT_EXTRA_ARGS"; } > "$dest/arm.txt"
    grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1 >> "$dest/arm.txt"
    grep -aE "COLD-EXCLUDED" "$dest/exp/migration_window.txt" 2>/dev/null >> "$dest/arm.txt"
    touch "$dest/.done"
    sed 's/^/[run]   /' "$dest/arm.txt"
  done
done
echo; echo "[run] finished $(date -u +%FT%TZ)"
