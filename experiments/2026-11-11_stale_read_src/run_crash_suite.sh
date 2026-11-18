#!/usr/bin/env bash
# Regression gate for the two 2026-11-11 migration fixes (tombstone window +
# unmerged-slot DEL/RMW admission). Both change what happens to a DELETE during
# a migration; the crash scenarios stress that far harder than HEALTHY does.
#
# Runs the standard 3->6 crash suite on the DEFAULT (3-replica) topology -- the
# configuration S1-S13 results were established on, so a regression shows up as
# a scenario that used to pass and now does not.
#
# Run ON THE CONTROLLER (redis0):  ./run_crash_suite.sh [scenario ...]
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6
export ROUNDS="${ROUNDS:-4}" SCALEOUT_MODE="${SCALEOUT_MODE:-pairwise}"
export CHUNK_SLOTS="${CHUNK_SLOTS:-171}" ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-500}"
export PROFILE="${PROFILE:-quick}" WORKLOAD="${WORKLOAD:-workloada_lin_quick_uniform}"
export YCSB_THREADS="${YCSB_THREADS:-400}" REPS="${REPS:-1}"
export OUT_ROOT="${OUT_ROOT:-/tmp/lincheck/crash_$(date -u +%Y%m%d_%H%M%S)}"
export SCALEOUT_EXTRA_ARGS="${SCALEOUT_EXTRA_ARGS:-} -e raft_election_timeout=$ELECTION_TIMEOUT_MS"
echo "OUT_ROOT=$OUT_ROOT  topology=${TOPO_LABEL:-default 3-replica}  scenarios: ${*:-default list}"
"$SC/run_all.sh" "$@"
sudo rm -rf "$here/data_crash"; sudo mkdir -p "$here/data_crash"
[ -f "$OUT_ROOT/summary.txt" ] && sudo cp "$OUT_ROOT/summary.txt" "$here/data_crash/summary.txt"
echo; echo "================= CRASH SUITE SUMMARY ================="
cat "$here/data_crash/summary.txt" 2>/dev/null
