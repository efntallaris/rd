#!/usr/bin/env bash
# Which node serves the stale value? -- HEALTHY on the 5-replica sg4, with the
# per-read source probe.
#
# BACKGROUND. 2026-11-11_healthy_3vs5: a no-fault 3 -> 6 scale-out with sg4 widened
# to five replicas failed lincheck, 30/200 keys VIOLATING, lost=false, while the
# identical 3-replica run passed 200/200. What is established:
#
#   - every violation is a STALE READ (a value already superseded by one an earlier
#     read returned); no lost writes, no reads-from-the-future
#   - all 30 violating keys are in sg4's range; sg5/sg6 migrated in the same run and
#     are clean
#   - all 54 stale reads land BEFORE their own slot range's WRITE_FLIP (closest 0.65 s)
#   - violations scale with each batch's exposure window: 0 / 4 / 12 / 14
#   - five replicas make the chain 4 hops instead of 2, so a batch takes 1.24 s to
#     reach RECP_DURABLE instead of 0.70 s (measured against sg5/sg6 in the same run)
#   - the server is clean: term never left 1, all five replicas byte-identical, every
#     postcheck PASS
#
# What is NOT established is which copy the stale value comes from, and the two
# candidates point at different fixes:
#
#   DONOR's frozen copy -> reads kept going to the old owner after writes moved on;
#                          fix the client's read/write handover
#   RECIPIENT           -> sg4 served a range it had not received yet (it advertises
#                          0:2729 from cluster creation); fix the advertised range
#
# LinHistoryClient now records "src" (the node whose reply supplied the value) on every
# read, so analyze_src.py can just read the answer off the history instead of inferring
# it. run_all_lin.sh calls setup_cluster.sh, which hashes ycsb_client/ and rebuilds +
# redeploys the instrumented client automatically -- no manual build step.
#
# REPS defaults to 3: one HEALTHY run produced 54 stale reads, enough to attribute, but
# the count varies with where reads land in the window. Three runs make a lopsided split
# (say 54-0) convincing rather than lucky.
#
# Run ON THE CONTROLLER (redis0):   ./run.sh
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
export REPS="${REPS:-3}"
export OUT_ROOT="${OUT_ROOT:-/tmp/lincheck/srcprobe_$(date -u +%Y%m%d_%H%M%S)}"

# ycsb_preconnect, corrected for THIS topology. env.sh (line 131) hardcodes
# 10.10.1.{4,5,6}:{8000,8001,8002}, which is right for the 3-replica baseline and wrong
# here: topology_5replica.yml puts sg4 on port 8003 across redis3,4,5,0,1, and redis3/4/5
# run NO instance on 8000 at all. So the stock list preconnects to three endpoints that
# do not exist and to none of sg4's. 2026-11-11_commit_point_5replica_3to6/run.sh says
# "sg4 is back on port 8000" -- that comment is stale, the topology it loads says 8003.
#
# preconnect is only connection warming (getOrOpen, failures ignored), so this does not
# change correctness -- but an un-warmed sg4 leader accepts 400 connections before it
# answers, which is a latency dip exactly in the migration window we are measuring.
# Removing it keeps the probe clean.
#   redis0=10.10.1.1 redis1=10.10.1.2 redis2=10.10.1.3
#   redis3=10.10.1.4 redis4=10.10.1.5 redis5=10.10.1.6
PRE_SG4=10.10.1.4:8003,10.10.1.5:8003,10.10.1.6:8003,10.10.1.1:8003,10.10.1.2:8003
PRE_SG5=10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8001
PRE_SG6=10.10.1.6:8002,10.10.1.4:8002,10.10.1.5:8002

export SCALEOUT_EXTRA_ARGS="${SCALEOUT_EXTRA_ARGS:-} -e @$SC/topology_5replica.yml \
 -e raft_election_timeout=$ELECTION_TIMEOUT_MS \
 -e ycsb_preconnect=$PRE_SG4,$PRE_SG5,$PRE_SG6"

echo "OUT_ROOT=$OUT_ROOT  topology=topology_5replica.yml (sg4 = 5 replicas on port 8003)"
echo "REPS=$REPS  scenario: HEALTHY"
echo "preconnect overridden for port 8003 (env.sh's list names no sg4 endpoint)"

"$SC/run_all.sh" HEALTHY

# Collect every repetition, not just the last: REPS>1 leaves one dir per run.
sudo rm -rf "$here/data"; sudo mkdir -p "$here/data"
i=0
for lin in $(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | tac); do
  i=$((i + 1))
  sudo mkdir -p "$here/data/run$i"
  sudo cp -r "$lin" "$here/data/run$i/lincheck"
done
[ -d /tmp/experiments/scaleout3to6_lin_healthy ] &&
  sudo cp -r /tmp/experiments/scaleout3to6_lin_healthy "$here/data/run$i/exp"
[ -f "$OUT_ROOT/summary.txt" ] && sudo cp "$OUT_ROOT/summary.txt" "$here/data/summary.txt"

echo
echo "================= WHO SERVED THE STALE VALUE ================="
for d in "$here"/data/run*/; do
  h="$d/lincheck/history.jsonl"
  [ -f "$h" ] || continue
  echo "--- $(basename "$d") ---"
  python3 "$here/analyze_src.py" "$h"
done
echo
cat "$here/data/summary.txt" 2>/dev/null
