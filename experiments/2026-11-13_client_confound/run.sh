#!/usr/bin/env bash
# Does the 5-replica pre-migration penalty survive a correct preconnect list and
# more client load?  (2026-11-13)
#
# WHY. The 2026-11-11_healthy_3vs5 pair measured 5 replicas 6.0% slower than 3 in the
# phase BEFORE the migration -- a phase in which only the 3-wide donors sg1-sg3 serve,
# so the replica count cannot act. mpstat showed donor CPU identical to the decimal
# (redis0 12.7% in both) and the only asymmetry on the load generators, which burned
# 1.7-2x the CPU in the 5-replica run.
#
# The mechanism is env.sh:131: ycsb_preconnect is hardcoded to
# 10.10.1.{4,5,6}:{8000,8001,8002}. Under topology_5replica.yml sg4 moves to port 8003,
# so three of those nine endpoints DO NOT EXIST and the client warms connections against
# dead sockets. The 3-replica arm's list is correct for its own topology. The published
# comparison therefore differs in two things, not one.
#
# ARMS (HEALTHY, no faults; NREP reps each):
#   A_REP3_400         topology.yml          400 thr   env.sh list (correct here)
#   B_REP5_400_broken  topology_5replica.yml 400 thr   env.sh list (BROKEN)  <- reproduces published
#   C_REP5_400_fixed   topology_5replica.yml 400 thr   PRE5 (correct)        <- decisive test
#   D_REP3_800         topology.yml          800 thr   env.sh list
#   E_REP5_800_fixed   topology_5replica.yml 800 thr   PRE5
#
# READS:  B vs C isolates the preconnect confound.  A vs C is the honest 3-vs-5.
#         A vs D and C vs E double the client load: if throughput rises, the servers had
#         headroom and the clients were the limit (mpstat said 13-25% of 20 cores).
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 SCALEOUT_MODE=pairwise CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform
export REPS=1                      # reps are driven here so each one is harvested separately

# redis0=10.10.1.1 redis1=.2 redis2=.3 redis3=.4 redis4=.5 redis5=.6
PRE5=10.10.1.4:8003,10.10.1.5:8003,10.10.1.6:8003,10.10.1.1:8003,10.10.1.2:8003
PRE5=$PRE5,10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8001
PRE5=$PRE5,10.10.1.6:8002,10.10.1.4:8002,10.10.1.5:8002

BASE="-e raft_election_timeout=$ELECTION_TIMEOUT_MS"
T5="-e @$SC/topology_5replica.yml"

arm_args() {
  case "$1" in
    A_REP3_400)        echo "$BASE" ;;
    B_REP5_400_broken) echo "$BASE $T5" ;;
    C_REP5_400_fixed)  echo "$BASE $T5 -e ycsb_preconnect=$PRE5" ;;
    D_REP3_800)        echo "$BASE" ;;
    E_REP5_800_fixed)  echo "$BASE $T5 -e ycsb_preconnect=$PRE5" ;;
  esac
}
arm_threads() { case "$1" in *_800*) echo 800 ;; *) echo 400 ;; esac; }

ARMS="${ARMS:-A_REP3_400 B_REP5_400_broken C_REP5_400_fixed D_REP3_800 E_REP5_800_fixed}"
NREP=${NREP:-2}
mkdir -p "$HERE/data"
echo "[run] start $(date -u +%FT%TZ)  reps=$NREP"
echo "[run] arms: $ARMS"

for rep in $(seq 1 "$NREP"); do
  for arm in $ARMS; do
    tag="${arm}_r${rep}"
    dest="$HERE/data/$tag"
    if [ -f "$dest/.done" ]; then echo "[run] skip $tag (already done)"; continue; fi
    export YCSB_THREADS=$(arm_threads "$arm")
    export SCALEOUT_EXTRA_ARGS="$(arm_args "$arm")"
    export OUT_ROOT="/tmp/lincheck/confound_${tag}"
    # env.sh:14 hardcodes EXP_PREFIX=scaleout3to6_, so collect_results always writes
    # this one path. Clear it first so a failed run cannot hand us the previous run's data.
    RES=/tmp/experiments/scaleout3to6_lin_healthy
    sudo rm -rf "$RES"
    echo
    echo "=================================================================="
    echo "[run] $tag  threads=$YCSB_THREADS  $(date -u +%T)"
    echo "[run]   extra: $SCALEOUT_EXTRA_ARGS"
    echo "=================================================================="
    "$SC/run_all.sh" HEALTHY
    rc=$?
    rm -rf "$dest"; mkdir -p "$dest"
    lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
    [ -n "$lin" ] && cp -r "$lin" "$dest/lincheck" 2>/dev/null
    if [ -d "$RES" ]; then
      sudo cp -r "$RES" "$dest/exp"
      sudo chown -R "$(id -un):$(id -gn)" "$dest"
    else
      echo "[run] WARNING: $RES missing -- no ycsb/mpstat for $tag"
    fi
    [ -d "$dest/exp" ] && python3 /users/entall/rd/experiments/tools/migration_window.py \
        "$dest/exp" > "$dest/exp/migration_window.txt" 2>&1
    { echo "threads=$YCSB_THREADS rc=$rc"; echo "args=$SCALEOUT_EXTRA_ARGS"; } > "$dest/arm.txt"
    grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1 >> "$dest/arm.txt"
    grep -aE "^\[OVERALL\], Throughput" "$dest"/exp/ycsb/*/tmp/ycsb_output_* 2>/dev/null >> "$dest/arm.txt"
    touch "$dest/.done"
    echo "[run] $tag collected -> $dest"
    sed 's/^/[run]   /' "$dest/arm.txt"
  done
done
echo
echo "[run] all arms finished $(date -u +%FT%TZ)"
