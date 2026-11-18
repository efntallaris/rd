#!/usr/bin/env bash
# 3 vs 5 replicas on a MID-SIZE workload: 5M keys instead of the quick profile's 300k.
# (2026-11-18)
#
# Why not ws30m (the "full" profile, 30M keys): it needs a snapshot that does not exist
# on this cluster (/mnt/aqsnap is not even mounted), and at ~11.6 GiB used_memory per
# instance the 5-replica topology's FOURTH instance on redis0/redis1 would not fit in
# 62.7 GiB. 5M keys loads fresh, needs no snapshot, and adds ~1.8 GB per instance.
#
# What this should and should not change, vs the quick profile:
#   NOT the transfer -- the migration ships fixed 2 MiB blocks per slot whatever is in
#   them (300k keys = ~18 KB per 2 MiB block), so donor->recipient stays ~0.50 s.
#   YES the index update / merge on the leader, which scales with real keys, and the
#   YCSB load the migration runs underneath.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500 PROFILE=quick
export WORKLOAD=workloada_lin_mid_uniform YCSB_THREADS=400 REPS=1
export SCALEOUT_MODE=pairwise          # production mode; deep is known-unsafe

PRE5=10.10.1.4:8003,10.10.1.5:8003,10.10.1.6:8003,10.10.1.1:8003,10.10.1.2:8003
PRE5=$PRE5,10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8001
PRE5=$PRE5,10.10.1.6:8002,10.10.1.4:8002,10.10.1.5:8002
BASE="-e raft_election_timeout=500"
T5="-e @$SC/topology_5replica.yml"

ARMS="${ARMS:-M3 M5}"; NREP=${NREP:-1}
mkdir -p "$HERE/data"
for rep in $(seq 1 "$NREP"); do
  for arm in $ARMS; do
    tag="${arm}_r${rep}"; dest="$HERE/data/$tag"
    [ -f "$dest/.done" ] && { echo "[mid] skip $tag"; continue; }
    case "$arm" in M5) export SCALEOUT_EXTRA_ARGS="$BASE $T5 -e ycsb_preconnect=$PRE5" ;;
                   *)  export SCALEOUT_EXTRA_ARGS="$BASE" ;; esac
    export OUT_ROOT="/tmp/lincheck/mid_${tag}"
    RES=/tmp/experiments/scaleout3to6_lin_healthy; sudo rm -rf "$RES"
    echo; echo "=========== $tag  5M keys  $(date -u +%T) ==========="
    "$SC/run_all.sh" HEALTHY; rc=$?
    rm -rf "$dest"; mkdir -p "$dest"
    lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
    [ -n "$lin" ] && cp -r "$lin" "$dest/lincheck" 2>/dev/null
    if [ -d "$RES" ]; then sudo cp -r "$RES" "$dest/exp"; sudo chown -R "$(id -un):$(id -gn)" "$dest"; fi
    [ -d "$dest/exp" ] && python3 /users/entall/rd/experiments/tools/migration_window.py "$dest/exp" > "$dest/exp/migration_window.txt" 2>&1
    { echo "workload=$WORKLOAD rc=$rc"; grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1;
      grep -aE "COLD-EXCLUDED" "$dest/exp/migration_window.txt" 2>/dev/null; } > "$dest/arm.txt"
    for h in redis0 redis1; do
      echo "mem $h: $(sudo ssh -o StrictHostKeyChecking=no $h 'free -g | awk "NR==2{print \$3\" used / \"\$2\" GiB\"}"' 2>/dev/null)" >> "$dest/arm.txt"
    done
    touch "$dest/.done"; sed 's/^/[mid]   /' "$dest/arm.txt"
  done
done
echo; echo "[mid] done $(date -u +%FT%TZ)"
