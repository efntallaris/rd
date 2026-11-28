#!/usr/bin/env bash
# WHY IS THE REPLICATION OVERHEAD FLAT ACROSS WORKLOAD MIXES? (2026-11-26)
#
# THE CLAIM UNDER TEST. The 3-replica arm serves ~10% less than the no-replication
# arm, and the SAME ~10% at 50/50 and at 95/5, even though 50/50 issues ~8x more
# writes per second (79.2 vs 9.6 kops/s of UPDATE). The draft paragraph concludes:
# "An overhead this insensitive to the write rate points instead at the replicas
# themselves, which occupy CPU and NIC on the same ten store nodes whether or not a
# write is in flight."
#
# WHY THAT DOES NOT FOLLOW YET. Every run so far had --raft.quorum-reads yes
# (lincheck/run_lin_scenario.sh:39, QUORUM_READS=${QUORUM_READS:-yes}, fed to
# tasks/cluster/start_redisraft_instances.yml:107). Under quorum reads a READ also
# takes the Raft round trip. So "cost per operation, charged on reads and writes
# alike" predicts a mix-invariant overhead just as exactly as "static cost of the
# followers' presence" does. Both hypotheses fit the flatness; the experiment that
# was supposed to separate them does not.
#
# TWO ARMS THAT DO SEPARATE THEM.
#
#   Q  spread3 topology, QUORUM_READS_LIST=no.
#      Reads stop paying the round trip; writes still pay it. If the overhead is
#      per-operation, 95/5 (95% reads) recovers nearly all of it and 50/50 recovers
#      about half -- the recovery must SCALE WITH THE READ FRACTION. If the overhead
#      is the followers' mere presence, neither mix moves.
#      NB this changes the consistency model, so it is a mechanism probe, not a
#      result to publish as the system's throughput.
#
#   L  topology_leaderalone.yml, quorum reads ON.
#      Same replication factor, same quorum reads, but the six donor followers move
#      off redis0/1/2 onto redis3..redis8, so each client-facing host runs ONE
#      redis-server instead of three. If co-residency is the cost, throughput rises
#      toward the no-replication number. If the round trip is the cost, it does not
#      rise -- the followers were already a NIC hop away in spread3 (sg1's leader
#      redis0 replicates to redis1 and redis2), so moving them changes nothing but
#      who shares a CPU. The two hypotheses predict opposite signs here.
#
#   N  norepl topology, QUORUM_READS_LIST=no. Control: a 1-node Raft group is its own
#      majority, so a quorum read there should cost ~nothing. If N moves, part of
#      what Q recovers is a single-node quorum-read cost rather than replication.
#
# BASELINES, already measured with quorum reads ON (experiments/2026-11-24_*):
#   before-migration throughput, sum over both YCSB clients, kops/s
#                     50/50            95/5
#   spread3 (R3)      158.4            192.7
#   norepl  (NR)      174.2            212.2
#   gap               +10.0%           +10.1%
#
# Everything else is held at the 2026-11-24 settings: deep depth 2, ROUNDS=4,
# CHUNK_SLOTS=171, election timeout 500 ms, 400 YCSB threads per client, 300k
# records, inventory_scale3to6_spread.ini, HEALTHY only, percentiles on.
#
# ARMS=... to run a subset; default is all five, most informative first.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"

W50=workloada_lin_quick_uniform     # 50 read / 50 update
W95=workloadb_lin_quick_uniform     # 95 read /  5 update

# redis0=.1 redis1=.2 ... redis9=.10. All nodes of all three recipient groups, as
# ycsb_preconnect expects (the client opens a socket to every recipient replica).
PRE_SPREAD3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000,10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001,10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002
# leaderalone: sg4 redis5/6/7 :8000, sg5 redis3/8/9 :8001, sg6 redis4/5/6 :8002
PRE_L=10.10.1.6:8000,10.10.1.7:8000,10.10.1.8:8000,10.10.1.4:8001,10.10.1.9:8001,10.10.1.10:8001,10.10.1.5:8002,10.10.1.6:8002,10.10.1.7:8002
PRE_NR=10.10.1.4:8000,10.10.1.7:8001,10.10.1.10:8002

HDR="-e ycsb_measurementtype=timeseries+hdrhistogram"
HDR="$HDR -e ycsb_hdr_percentiles=50,90,95,99,99.9,99.99 -e ycsb_hdr_fileoutput=true"

# arm -> topology, preconnect, workload, quorum reads
arm_cfg() {
  case "$1" in
    L95) echo "topology_leaderalone.yml $PRE_L       $W95 yes" ;;
    Q95) echo "topology_spread3.yml     $PRE_SPREAD3 $W95 no"  ;;
    Q50) echo "topology_spread3.yml     $PRE_SPREAD3 $W50 no"  ;;
    L50) echo "topology_leaderalone.yml $PRE_L       $W50 yes" ;;
    N95) echo "topology_norepl.yml      $PRE_NR      $W95 no"  ;;
    N50) echo "topology_norepl.yml      $PRE_NR      $W50 no"  ;;
    *)   echo "" ;;
  esac
}

# ONE campaign at a time. run_all_lin.sh's lock only refuses a holder whose name
# lacks "lincheck", so a second lincheck campaign would overwrite this one's lock
# and both would corrupt each other. Wait it out.
for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[why] cluster free at $(date -u +%FT%TZ)"

for arm in ${ARMS:-L95 Q95 Q50 L50 N95 N50}; do
  read -r topo pre wl qr <<<"$(arm_cfg "$arm")"
  if [ -z "${topo:-}" ]; then echo "[why] unknown arm $arm, skipping"; continue; fi

  dest="$HERE/data/$arm"
  export WORKLOAD="$wl"
  # QUORUM_READS_LIST, not QUORUM_READS: run_all_lin.sh:43 loops over
  # ${QUORUM_READS_LIST:-yes} and sets QUORUM_READS=$qr itself at line 51, so an
  # exported QUORUM_READS is silently overwritten. The lincheck output directory is
  # named HEALTHY_q<yes|no>_<ts>, which the HEALTHY_q*_* glob below still matches.
  export QUORUM_READS_LIST="$qr"
  export SCALEOUT_MODE=deep
  export OUT_ROOT="/tmp/lincheck/why_${arm}"
  export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=$ELECTION_TIMEOUT_MS -e @$SC/$topo -e ycsb_preconnect=$pre -e scaleout_depth=2 $HDR"

  # Clear the controller-side results tree FIRST: collect_results.yml ADDS to
  # /tmp/experiments/<name>/logs/<host>/tmp/redis_logs/, so a previous run's node
  # logs survive there and migration_window.py reads an old TXN_START as this run's
  # start (that is how a 6.86 s window was once reported as 13280 s).
  RES=/tmp/experiments/scaleout3to6_lin_healthy
  sudo rm -rf "$RES"

  echo; echo "########## WHY $arm: topo=$topo workload=$wl quorum_reads=$qr  $(date -u +%T) ##########"
  "$SC/run_all.sh" HEALTHY; rc=$?

  sudo rm -rf "$dest"; mkdir -p "$dest"
  lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
  [ -n "$lin" ] && sudo cp -r "$lin" "$dest/lincheck"
  if [ -d "$RES" ]; then sudo cp -r "$RES" "$dest/exp"; else echo "[why] WARNING: no exp for $arm"; fi
  sudo chown -R "$(id -un):$(id -gn)" "$dest"
  [ -d "$dest/exp" ] && python3 -I /users/entall/rd/experiments/tools/migration_window.py "$dest/exp" \
      > "$dest/exp/migration_window.txt" 2>&1
  { echo "arm=$arm rc=$rc"; echo "topology=$topo"; echo "workload=$wl"; echo "quorum_reads=$qr";
    echo "preconnect=$pre"; echo "args=$SCALEOUT_EXTRA_ARGS"; } > "$dest/arm.txt"
  grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1 >> "$dest/arm.txt"
  grep -aE "^linearizable keys" "$dest/lincheck/lincheck.txt" 2>/dev/null >> "$dest/arm.txt"
  grep -aE "COLD-EXCLUDED|^  FULL" "$dest/exp/migration_window.txt" 2>/dev/null >> "$dest/arm.txt"
  echo "---- $arm ----"; sed 's/^/[why]   /' "$dest/arm.txt"
  python3 -I "$HERE/scripts/before_after.py" "$dest/exp" 2>&1 | sed 's/^/[why]   /'
done

echo; echo "[why] finished $(date -u +%FT%TZ)"
