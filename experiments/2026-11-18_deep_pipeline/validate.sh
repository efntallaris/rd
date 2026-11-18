#!/usr/bin/env bash
# Validate deep pipelining (pair-major) against pairwise.  (2026-11-18)
#
# Phase 1  matrix: pairwise vs deep, 3 and 5 replicas, 2 reps each (8 runs).
# Phase 2  crash suite under deep, 3 replicas -- the real question. deep keeps TWO
#          commit sessions open on one recipient, and the round-major variant failed
#          lincheck 1 run in 2 from that exposure. A leader killed mid-migration with
#          two open sessions is where it breaks if it breaks.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

echo "############ PHASE 1: matrix ############"
NREP=2 ARMS="P3 P5 D3 D5" "$HERE/run.sh"

echo
echo "############ PHASE 2: crash suite under deep (3 replicas) ############"
export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500 PROFILE=quick \
       WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1 \
       SCALEOUT_MODE=deep SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=500" \
       OUT_ROOT=/tmp/lincheck/deep_crash
mkdir -p "$HERE/crash"
"$SC/run_all.sh" HEALTHY S1 S2 S5 S9 S10 S11 S12
cp "$OUT_ROOT/summary.txt" "$HERE/crash/summary.txt" 2>/dev/null
echo; echo "---- crash suite summary ----"; cat "$HERE/crash/summary.txt" 2>/dev/null
echo; echo "[validate] finished $(date -u +%FT%TZ)"
