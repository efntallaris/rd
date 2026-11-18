#!/usr/bin/env bash
# Q1-Q4: the commit point with a FIVE-replica sg4, inside the REAL 3 -> 6 scale-out.
#
# This supersedes 2026-11-11_commit_point_5replica (inventory_5replica.ini), which ran the
# old single-recipient layout -- 3 donors into ONE recipient, no concurrent pairs, and
# ycsb0/ycsb1 doubling as replicas. Those results hold for the quorum claim but are not
# comparable to S1-S13. Here the 3 -> 6 shape is intact (three pairs migrating pairwise,
# ycsb0/ycsb1 pure load generators) and only sg4 is widened to 5, which is the group every
# Q scenario kills.
#
#   sg4 = redis3,redis4,redis5,redis0,redis1 on port 8003 (majority 3 of 5)
#   chain redis3 -> redis4 -> redis5 -> redis0 -> redis1; sg5/sg6 stay 3-wide
#
#   Q1  1 of 5  no majority, round on the dead leader only   -> retransfer
#   Q2  2 of 5  no majority, one live follower holds it      -> resend, no corruption
#   Q3  3 of 5  majority of the data, entry not logged       -> no donor resend
#   Q4  3 of 5  majority + RECP_DURABLE committed            -> no donor resend
#
# Q2 is the state that cannot be built at n=3 (there, leader+F1 is already a majority).
#
# postcheck needs no SG4_HOSTS here: the 3 -> 6 path writes AQ_TOPOLOGY, and postcheck.py
# rebuilds DONORS/RECIPIENTS from it, picking up all five sg4 members.
#
# Run ON THE CONTROLLER (redis0):   ./run.sh [scenario ...]
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

SUITE=(HEALTHY Q1 Q2 Q3 Q4)
[ $# -eq 0 ] && set -- "${SUITE[@]}"

export ROUNDS="${ROUNDS:-4}"
export SCALEOUT_MODE="${SCALEOUT_MODE:-pairwise}"
export CHUNK_SLOTS="${CHUNK_SLOTS:-171}"
export ELECTION_TIMEOUT_MS="${ELECTION_TIMEOUT_MS:-500}"
export PROFILE="${PROFILE:-quick}"
export WORKLOAD="${WORKLOAD:-workloada_lin_quick_uniform}"
export YCSB_THREADS="${YCSB_THREADS:-400}"
export OUT_ROOT="${OUT_ROOT:-/tmp/lincheck/q36_$(date -u +%Y%m%d_%H%M%S)}"
# No INVENTORY override: every sg4 member is a redis host, so the SAME inventory as the
# 3-replica baseline (inventory_scale3to6.ini, via env.sh) deploys all five. That is what makes
# the 3-vs-5 comparison honest -- same hosts, same inventory, one variable changed.

# The topology override must come AFTER env.sh's own "-e @topology.yml" -- ansible takes the
# LAST -e for a key -- and SCALEOUT_EXTRA_ARGS is appended last (env.sh:134), so this wins.
# ycsb_preconnect is NOT overridden: sg4 is back on port 8000 (the 8003 variant gave stale
# reads on a no-fault run, see topology_5replica.yml), so env.sh's default list is correct.
export SCALEOUT_EXTRA_ARGS="${SCALEOUT_EXTRA_ARGS:-} -e @$SC/topology_5replica.yml \
 -e raft_election_timeout=$ELECTION_TIMEOUT_MS"

echo "OUT_ROOT=$OUT_ROOT  topology=topology_5replica.yml (sg4 = 5 replicas: redis3,4,5 + redis0,redis1)"
echo "scenarios: $*"

"$SC/run_all.sh" "$@"

for s in "$@"; do
  exp=scaleout3to6_crash_${s,,}; [ "$s" = HEALTHY ] && exp=scaleout3to6_lin_healthy
  lin=$(ls -1dt "$OUT_ROOT"/${s}_q*_* 2>/dev/null | head -1)
  sudo rm -rf "$here/data/$s"; sudo mkdir -p "$here/data/$s"
  [ -d "/tmp/experiments/$exp" ] && sudo cp -r "/tmp/experiments/$exp" "$here/data/$s/exp"
  [ -n "$lin" ] && sudo cp -r "$lin" "$here/data/$s/lincheck"
done
[ -f "$OUT_ROOT/summary.txt" ] && sudo cp "$OUT_ROOT/summary.txt" "$here/data/summary.txt"
tail -n $# "$OUT_ROOT/summary.txt" 2>/dev/null
