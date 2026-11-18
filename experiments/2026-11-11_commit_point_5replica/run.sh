#!/usr/bin/env bash
# Q1-Q4: the commit point on a FIVE-replica recipient (ansible/crash/scenarios.env).
#
# Topology (inventory_5replica.ini), the SINGLE-recipient one -- NOT the 3 -> 6 pairs:
#   donors    sg1 redis0:8000, sg2 redis1:8001, sg3 redis2:8002
#   recipient sg4 redis3:8000, chain redis3 -> redis4 -> redis5 -> ycsb1 -> ycsb0
#
# A majority is 3 of 5 (leader + 2 followers), so there is a state the 3-replica
# S10-S12 cannot express: the round held by the leader and exactly ONE follower --
# a live replica has it, and it is still not committed. That is Q2, and it is the
# reason this suite exists.
#
#   Q1  1 of 5  no majority, round only on the (dead) leader   -> retransfer
#   Q2  2 of 5  no majority, but one live follower holds it     -> retransfer, no corruption
#   Q3  3 of 5  majority of the data, RECP_DURABLE not logged   -> no donor resend
#   Q4  3 of 5  majority + RECP_DURABLE committed              -> no donor resend
#
# SG4_HOSTS is REQUIRED here: postcheck.py defaults to "redis3 redis4 redis5" and would
# silently check only 3 of the 5 replicas (the gap the existing 5-replica S6/S7 run with).
#
# Run ON THE CONTROLLER (redis0):   ./run.sh [scenario ...]
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
ANS=/users/entall/rd/ansible

SUITE=(HEALTHY Q1 Q2 Q3 Q4)
[ $# -eq 0 ] && set -- "${SUITE[@]}"

export INVENTORY="${INVENTORY:-inventory_5replica.ini}"
export SG4_HOSTS="${SG4_HOSTS:-redis3 redis4 redis5 ycsb1 ycsb0}"
export YCSB_THREADS="${YCSB_THREADS:-400}"
export PROFILE="${PROFILE:-quick}"
export WORKLOAD="${WORKLOAD:-workloada_lin_quick_uniform}"
export OUT_ROOT="${OUT_ROOT:-/tmp/lincheck/q5rep_$(date -u +%Y%m%d_%H%M%S)}"
# SCENARIOS_ENV is left at its default (ansible/crash/scenarios.env): do NOT source the
# 3 -> 6 env.sh here, it would switch the topology to the three donor/recipient pairs.

echo "OUT_ROOT=$OUT_ROOT  INVENTORY=$INVENTORY"
echo "SG4_HOSTS=$SG4_HOSTS"
echo "scenarios: $*"

"$ANS/lincheck/run_all_lin.sh" "$@"

for s in "$@"; do
  exp=crash_${s,,}; [ "$s" = HEALTHY ] && exp=lin_healthy
  lin=$(ls -1dt "$OUT_ROOT"/${s}_q*_* 2>/dev/null | head -1)
  sudo rm -rf "$here/data/$s"; sudo mkdir -p "$here/data/$s"
  for cand in "/tmp/experiments/$exp" "/tmp/experiments/scaleout3to6_$exp"; do
    [ -d "$cand" ] && sudo cp -r "$cand" "$here/data/$s/exp" && break
  done
  [ -n "$lin" ] && sudo cp -r "$lin" "$here/data/$s/lincheck"
done

[ -f "$OUT_ROOT/summary.txt" ] && sudo cp "$OUT_ROOT/summary.txt" "$here/data/summary.txt"
tail -n $# "$OUT_ROOT/summary.txt" 2>/dev/null
