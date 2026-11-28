#!/usr/bin/env bash
# 3-vs-5 replicas on the LINK-DISJOINT placement over all 10 redis hosts (2026-11-19).
#
# WHY. The baseline topologies put all three recipient chains on redis3/4/5, so a pair's
# tail hop and the next pair's first hop are the same directed link (migrate_pairwise
# admits ~0.23 s for it), and topology_5replica.yml put sg4's F3/F4 on redis0/redis1,
# which are donor leaders -- redis0 then sent its migration copy and a chain relay at the
# same time in the same direction, 978/1013 ms against ~505/~524 solo (REPRODUCE.md 5).
# The cluster actually has 12 nodes (redis0-9 + ycsb0-1); REPRODUCE.md 0 still says eight.
# Spreading the chains over redis3-redis9 removes both collisions. Verified offline:
#   python3 check_disjoint.py <topology.yml>   -> LINK-DISJOINT for both arms here,
#                                                 HAS COLLISIONS for both baselines.
#
# ARMS, both --mode pairwise, differing in exactly one thing (sg4's width):
#   S3  topology_spread3.yml   sg4 = redis3,4,5
#   S5  topology_spread5.yml   sg4 = redis3,4,5,8,9
#
# NOT comparable to the 9.04/9.08 s and 11.07/11.14 s of 2026-11-18: that was the
# colliding placement. These runs are a new baseline.
#
# PRECONNECT. env.sh hardcodes ycsb_preconnect to ports 8000/8001/8002 of redis3-5.
# sg5 and sg6 are no longer there, so BOTH arms must override it or the client warms
# connections against dead sockets -- the trap REPRODUCE.md 2 describes. Unlike
# topology_5replica.yml, sg4 stays on port 8000 in both arms, so the only difference
# between PRE3 and PRE5 is sg4's two extra endpoints.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini
# REDIS_HOSTS and LOG_HOSTS are deliberately NOT set here. They used to be hardcoded
# to redis0..redis5 in setup_cluster.sh:34 and run_lin_scenario.sh:117, independently
# of INVENTORY -- so redis6-9 went unbuilt (setup) and their logs unfetched (postcheck
# "indexed FAIL ... no log", which failed S3_r1 on 2026-11-19 despite 200/200
# linearizable and every data check PASS). Both now derive from $INVENTORY via
# ansible/inv_hosts.py. Leaving them unset keeps that fix under test instead of
# masking it with an override.

# redis0=.1 redis1=.2 redis2=.3 redis3=.4 redis4=.5 redis5=.6
# redis6=.7 redis7=.8 redis8=.9 redis9=.10
SG4_3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
SG4_5=$SG4_3,10.10.1.9:8000,10.10.1.10:8000
SG5=10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
SG6=10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002
PRE3=$SG4_3,$SG5,$SG6
PRE5=$SG4_5,$SG5,$SG6

BASE="-e raft_election_timeout=$ELECTION_TIMEOUT_MS"
arm_args() {
  case "$1" in
    S3) echo "$BASE -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3" ;;
    S5) echo "$BASE -e @$SC/topology_spread5.yml -e ycsb_preconnect=$PRE5" ;;
    # DEPTH. scaleout_pairs.py caps rounds in flight per pair at --depth (default 2), and
    # until 2026-11-19 nothing passed it: tasks/cluster/scaleout_pairs_migrate.yml sent
    # --mode but not --depth, so every deep run was depth 2 whatever the arm. At five
    # replicas the chain is two hops longer, so depth 2 leaves the pipeline stalled waiting
    # on the commit it was supposed to overlap -- the cap binds before the chain does.
    # Three replicas at depth 2, five at depth 3 is where it stops binding.
    D3) echo "$BASE -e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3 -e scaleout_depth=2" ;;
    D5) echo "$BASE -e @$SC/topology_spread5.yml -e ycsb_preconnect=$PRE5 -e scaleout_depth=3" ;;
  esac
}
# S* = pairwise (the trustworthy baseline). D* = deep: the next round is dispatched at the
# previous one's BACKPATCH (RDMA copy complete) instead of its commit. Deep is known-unsafe
# -- 3 lincheck passes in 13 runs and 0 of 8 crash scenarios on 2026-11-18 -- so its arms are
# measured and reported WITH their verdicts, never folded into the baseline.
#
# Caveat on the placement: topology_spread{3,5}.yml are proven link-disjoint for the PAIRWISE
# schedule (round i's post-majority tail overlapping round i+1's head). Deep holds up to
# --depth 2 rounds of the SAME pair in flight, so round i's whole chain can overlap round
# i+1's copy and first hop -- a wider window than check_disjoint.py models. The no-shared-link
# property is therefore not guaranteed to hold under deep.
arm_mode() {
  case "$1" in
    D*) echo deep ;;
    *)  echo pairwise ;;
  esac
}

ARMS="${ARMS:-S3 S5}"
NREP=${NREP:-2}
mkdir -p "$HERE/data"
echo "[run] start $(date -u +%FT%TZ)  arms: $ARMS  reps=$NREP  mode=pairwise"

for rep in $(seq 1 "$NREP"); do
  for arm in $ARMS; do
    tag="${arm}_r${rep}"; dest="$HERE/data/$tag"
    [ -f "$dest/.done" ] && { echo "[run] skip $tag"; continue; }
    export SCALEOUT_MODE=$(arm_mode "$arm")
    export SCALEOUT_EXTRA_ARGS="$(arm_args "$arm")"
    export OUT_ROOT="/tmp/lincheck/spread_${tag}"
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
