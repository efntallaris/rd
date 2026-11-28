#!/usr/bin/env bash
# 3-vs-5 replicas, REPEATED, on the current build (2026-11-27).
#
# WHY A RE-RUN RATHER THAN MORE REPS IN 2026-11-19_link_disjoint/data. Those runs predate
# the rdmaWriteFlipSync fix in redis/src/cluster_rdma.c (the node count in RAFT.SHARDGROUP
# WRITE_FLIP was hardcoded to 3, so a group whose width is not 3 got a wrong-arity error).
# The 5-replica arm has never been measured against that fix, so pooling new reps with the
# old ones would mix two builds under one label. Fresh directory, all twelve runs on the
# build that is deployed now.
#
# WHAT IS HELD FIXED, identical to 2026-11-19_link_disjoint/run.sh so the configurations are
# comparable: ROUNDS=4 (683 slots per round; 4 rounds move all 2730 slots a donor gives up),
# CHUNK_SLOTS=171, election timeout 500 ms, PROFILE=quick (300k keys, 90 s run),
# workloada_lin_quick_uniform, 400 YCSB threads per client, inventory_scale3to6_spread.ini,
# HEALTHY only.
#
# ARMS. The single variable is sg4's width (3 or 5 nodes); S/D is the schedule.
#   S3  topology_spread3.yml  pairwise
#   S5  topology_spread5.yml  pairwise
#   D3  topology_spread3.yml  deep, depth 2
#   D5  topology_spread5.yml  deep, depth 3
# DEPTH: scaleout_pairs.py caps rounds in flight per pair at --depth. At five replicas the
# chain is two hops longer, so depth 2 leaves the pipeline waiting on the commit it was
# meant to overlap -- the cap binds before the chain does. 3 replicas at 2, 5 at 3.
#
# DEEP IS REPORTED WITH ITS VERDICT, never folded into the baseline: it was 3 lincheck
# passes in 13 runs on 2026-11-18 before the migration-correctness fixes. Every run here
# writes its own OVERALL line into arm.txt.
#
# PLACEMENT CAVEAT. check_disjoint.py proves topology_spread{3,5}.yml link-disjoint for the
# PAIRWISE schedule (round i's post-majority tail overlapping round i+1's head). Deep holds
# up to --depth rounds of the SAME pair in flight, a wider window than the checker models,
# so the no-shared-link property is not guaranteed for D3/D5.
#
# REP-MAJOR on purpose: all four arms at rep 1, then rep 2, then rep 3. If the campaign dies
# part way the coverage stays balanced across arms instead of complete for the first one.
# Resumable: a finished run drops .done and is skipped.
#
#   ./run.sh                 12 runs: 3 reps x S3 S5 D3 D5
#   ARMS="D5" NREP=1 ./run.sh    one arm
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"
# REDIS_HOSTS and LOG_HOSTS are deliberately NOT set: they derive from $INVENTORY via
# ansible/inv_hosts.py, and leaving them unset keeps that fix under test rather than
# masking it with an override (2026-11-19: redis6-9 went unbuilt and their logs unfetched).

# redis0=.1 redis1=.2 ... redis9=.10. ycsb_preconnect must list every recipient replica:
# env.sh hardcodes the nine endpoints of redis3-5 and sg5/sg6 no longer live there.
SG4_3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
SG4_5=$SG4_3,10.10.1.9:8000,10.10.1.10:8000      # sg4 also on redis8, redis9
# All three recipients at five nodes (topology_spread5_all.yml). 15 endpoints:
#   sg4 8000  r3 r4 r5 r6 r7     sg5 8001  r8 r9 r3 r4 r5     sg6 8002  r6 r7 r8 r9 r3
A5_SG4=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000,10.10.1.7:8000,10.10.1.8:8000
A5_SG5=10.10.1.9:8001,10.10.1.10:8001,10.10.1.4:8001,10.10.1.5:8001,10.10.1.6:8001
A5_SG6=10.10.1.7:8002,10.10.1.8:8002,10.10.1.9:8002,10.10.1.10:8002,10.10.1.4:8002
PRE_A5=$A5_SG4,$A5_SG5,$A5_SG6
SG5=10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
SG6=10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002
PRE3=$SG4_3,$SG5,$SG6
PRE5=$SG4_5,$SG5,$SG6

BASE="-e raft_election_timeout=$ELECTION_TIMEOUT_MS"
arm_args() {
  case "$1" in
    S3) echo "$BASE -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3" ;;
    S5) echo "$BASE -e @$SC/topology_spread5.yml -e ycsb_preconnect=$PRE5" ;;
    D3) echo "$BASE -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3 -e scaleout_depth=2" ;;
    D5) echo "$BASE -e @$SC/topology_spread5.yml -e ycsb_preconnect=$PRE5 -e scaleout_depth=3" ;;
    # ALL THREE recipient groups at five nodes, not just sg4. Every pair pays the extra
    # chain hop, so this is the cost of a 5-wide cluster rather than of one 5-wide group.
    A5) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5" ;;
    E5) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=3" ;;
    # DEPTH SWEEP. scaleout_pairs.py caps rounds in flight per pair at --depth. With
    # ROUNDS=4 a pair has four rounds, so depth 4 is fully unrolled and nothing above it
    # can differ. N* is the narrow chain (3 nodes), where deep at depth 2 was measured
    # over-driving the hop -- async inflating 0.56 -> 0.75 s across the four rounds while
    # pairwise stayed flat. W* is the all-5 chain, where depth 3 stayed flat. Each run is
    # scored on duration, on how many same-host transfer overlaps tx_overlap.py finds, and
    # on whether lincheck still passes: more rounds in flight is also more correctness risk.
    N1) echo "$BASE -e @$SC/topology_spread3.yml     -e ycsb_preconnect=$PRE3   -e scaleout_depth=1" ;;
    N2) echo "$BASE -e @$SC/topology_spread3.yml     -e ycsb_preconnect=$PRE3   -e scaleout_depth=2" ;;
    N3) echo "$BASE -e @$SC/topology_spread3.yml     -e ycsb_preconnect=$PRE3   -e scaleout_depth=3" ;;
    N4) echo "$BASE -e @$SC/topology_spread3.yml     -e ycsb_preconnect=$PRE3   -e scaleout_depth=4" ;;
    W1) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=1" ;;
    W2) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=2" ;;
    W3) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=3" ;;
    W4) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=4" ;;
    # CUT-THROUGH PROTOTYPE A/B, all three groups at five nodes (the widest chain, so
    # the most hops to shorten). CP*/CD* are pairwise/deep; the 0 arms run the NEW
    # binary with the flag OFF and must reproduce A5 15.16 s and E5 9.07 s -- that is
    # the check that the change is inert when disabled, before any claim about the 1
    # arms. K=171 matches rdma_transfer_chunk_slots, so a chunk notice lines up with a
    # donor chunk.
    CP0) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e rdma_chain_cut_through_slots=0" ;;
    CP1) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e rdma_chain_cut_through_slots=171" ;;
    CD0) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=3 -e rdma_chain_cut_through_slots=0" ;;
    CD1) echo "$BASE -e @$SC/topology_spread5_all.yml -e ycsb_preconnect=$PRE_A5 -e scaleout_depth=3 -e rdma_chain_cut_through_slots=171" ;;
  esac
}
arm_mode() { case "$1" in CD*) echo deep ;; CP*) echo pairwise ;; D*|E*|N*|W*) echo deep ;; *) echo pairwise ;; esac; }

# ONE campaign at a time. run_all_lin.sh's lock only refuses a holder whose name lacks
# "lincheck", so a second lincheck campaign would overwrite this one's lock and both would
# corrupt each other. Wait it out instead.
for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[3v5] cluster free at $(date -u +%FT%TZ)"

ARMS="${ARMS:-S3 S5 D3 D5}"
NREP=${NREP:-3}
mkdir -p "$HERE/data"
echo "[3v5] arms: $ARMS   reps: $NREP   $(( $(echo $ARMS | wc -w) * NREP )) runs"

for rep in $(seq 1 "$NREP"); do
  for arm in $ARMS; do
    tag="${arm}_r${rep}"; dest="$HERE/data/$tag"
    [ -f "$dest/.done" ] && { echo "[3v5] skip $tag (already done)"; continue; }
    export SCALEOUT_MODE=$(arm_mode "$arm")
    export SCALEOUT_EXTRA_ARGS="$(arm_args "$arm")"
    export OUT_ROOT="/tmp/lincheck/r3v5_${tag}"
    # Clear the controller-side tree FIRST: collect_results.yml ADDS to
    # /tmp/experiments/<name>/logs/<host>/tmp/redis_logs/, so a previous run's node logs
    # survive and migration_window.py reads an old TXN_START as this run's start.
    RES=/tmp/experiments/scaleout3to6_lin_healthy
    sudo rm -rf "$RES"
    echo; echo "=================================================================="
    echo "[3v5] $tag  mode=$SCALEOUT_MODE  $(date -u +%T)"
    echo "=================================================================="
    "$SC/run_all.sh" HEALTHY; rc=$?
    sudo rm -rf "$dest"; mkdir -p "$dest"
    lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
    [ -n "$lin" ] && sudo cp -r "$lin" "$dest/lincheck"
    if [ -d "$RES" ]; then sudo cp -r "$RES" "$dest/exp"; else echo "[3v5] WARNING: no exp for $tag"; fi
    sudo chown -R "$(id -un):$(id -gn)" "$dest"
    [ -d "$dest/exp" ] && python3 -I /users/entall/rd/experiments/tools/migration_window.py "$dest/exp" \
        > "$dest/exp/migration_window.txt" 2>&1
    { echo "arm=$arm rep=$rep mode=$SCALEOUT_MODE rc=$rc"; echo "args=$SCALEOUT_EXTRA_ARGS"; } > "$dest/arm.txt"
    grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1 >> "$dest/arm.txt"
    grep -aE "^linearizable keys" "$dest/lincheck/lincheck.txt" 2>/dev/null >> "$dest/arm.txt"
    grep -aE "COLD-EXCLUDED|^  FULL" "$dest/exp/migration_window.txt" 2>/dev/null >> "$dest/arm.txt"
    touch "$dest/.done"
    sed 's/^/[3v5]   /' "$dest/arm.txt"
  done
done
echo; echo "[3v5] finished $(date -u +%FT%TZ)"
