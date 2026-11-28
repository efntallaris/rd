#!/usr/bin/env bash
# Crash suite on the LINK-DISJOINT placement (2026-11-19). REPRODUCE.md section 3 with
# SCALEOUT_MODE=pairwise, but on topology_spread3.yml instead of the default topology.yml.
#
# Three overrides the section-3 recipe does not carry, all required here:
#   INVENTORY      the 10-host inventory (REDIS_HOSTS/LOG_HOSTS now derive from it)
#   SCENARIOS_ENV  scenarios_spread.env -- S9 kills sg5's leader BY HOSTNAME, and sg5 moved
#                  from redis4 to redis6; without this the second kill hits a pidfile that
#                  does not exist and S9 silently stops being a cross-pair double crash
#   ycsb_preconnect  env.sh hardcodes redis3-5; sg5/sg6 are no longer there
#
# Not comparable to the committed 2026-11-07 suite table: that ran the colliding placement.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1
export SCALEOUT_MODE=pairwise
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"
export OUT_ROOT=/tmp/lincheck/spread_crash

PRE3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
PRE3=$PRE3,10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
PRE3=$PRE3,10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002
export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=$ELECTION_TIMEOUT_MS -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3"

echo "[crash] start $(date -u +%FT%TZ)  mode=$SCALEOUT_MODE  scenarios=$SCENARIOS_ENV"
"$SC/run_all.sh" HEALTHY S1 S2 S5 S9 S10 S11 S12
rc=$?
mkdir -p "$HERE/crash"
cp "$OUT_ROOT/summary.txt" "$HERE/crash/summary.txt" 2>/dev/null
echo; echo "---- summary.txt ----"; cat "$HERE/crash/summary.txt" 2>/dev/null
echo "[crash] finished $(date -u +%FT%TZ) rc=$rc"
