#!/usr/bin/env bash
# Two fault-free 3 -> 6 scale-outs, re-run for LATENCY PERCENTILES (2026-11-24).
#
# WHY A RE-RUN. Every result so far ran YCSB with measurementtype=timeseries, which reports
# avg/min/max and a one-per-second average, and NO percentiles. p99 cannot be recovered from
# those logs: MaxLatency is a single worst operation, and a mean per second says nothing about
# a tail. So the two arms of the replication comparison are repeated with percentiles on.
#
# WHAT CHANGED IN THE HARNESS, and why it is not just measurementtype=hdrhistogram:
#   plain hdrhistogram replaces the status line's "[READ AverageLatency(us)=...]" with
#   "[READ: Count=..., 99=...]", and every figure and CSV under experiments/ parses the former
#   out of the per-second status line. Switching outright would have bought percentiles and
#   destroyed the throughput/latency time series in the same move -- and made these runs
#   non-comparable with the ones already reported.
#   ycsb_client Measurements.java therefore gained measurementtype=timeseries+hdrhistogram:
#   both measurements record every operation, the status line stays byte-identical to
#   timeseries, and the Hdr half exports under "Hdr<OP>" so it ADDS
#   "[HdrREAD], 99thPercentileLatency(us), ..." without touching the keys the old parsers read.
#   hdrhistogram.fileoutput=true also writes a per-second interval log to
#   /tmp/ycsb_output_hdr_Hdr<OP>.hdr -- which matches the ycsb_output_* pattern that
#   run_lin_scenario.sh cleans and collect_results.yml fetches, so it rides along for free and
#   makes per-phase (before / during / after the migration) percentiles recoverable.
#
# ARMS, identical in everything except the replication factor:
#   R3  topology_spread3.yml  3 nodes per shardgroup   preconnect = 9 endpoints
#   NR  topology_norepl.yml   1 node per shardgroup    preconnect = 3 endpoints
# Both: deep at depth 2, ROUNDS=4, CHUNK_SLOTS=171, election timeout 500 ms,
# workloada_lin_quick_uniform (50/50), 400 YCSB threads, inventory_scale3to6_spread.ini.
# These reproduce the arms whose throughput was compared on 2026-11-24
# (3 replicas 7.06 s / no replication 6.99 s COLD-EXCLUDED).
#
# ONLY HEALTHY in both arms: a crash is not a recoverable fault with one node per group.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
# WORKLOAD and DATA are overridable so the same script runs the 95/5 pair into its own
# directory tree without touching the 50/50 results:
#   WORKLOAD=workloadb_lin_quick_uniform DATA=data_95_5 ./run_hdr.sh
export PROFILE=quick YCSB_THREADS=400 REPS=1
export WORKLOAD="${WORKLOAD:-workloada_lin_quick_uniform}"
DATA="${DATA:-data}"
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"

# redis0=.1 redis1=.2 redis2=.3 redis3=.4 redis4=.5 redis5=.6 redis6=.7 redis7=.8 redis8=.9 redis9=.10
SG4_3=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000
SG5=10.10.1.7:8001,10.10.1.8:8001,10.10.1.9:8001
SG6=10.10.1.10:8002,10.10.1.4:8002,10.10.1.5:8002
PRE3=$SG4_3,$SG5,$SG6
PRE1=10.10.1.4:8000,10.10.1.7:8001,10.10.1.10:8002

# The percentile knobs, the same for both arms. 50,90,95,99,99.9,99.99: p99.99 at ~12M ops
# per client is ~1200 samples, which is still a number; a higher one would not be.
HDR="-e ycsb_measurementtype=timeseries+hdrhistogram"
HDR="$HDR -e ycsb_hdr_percentiles=50,90,95,99,99.9,99.99 -e ycsb_hdr_fileoutput=true"

# ONE campaign at a time. run_all_lin.sh's lock only refuses a holder whose name lacks
# "lincheck", so a second lincheck campaign would overwrite this one's lock and both would
# corrupt each other. Wait it out instead.
for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[hdr] cluster free at $(date -u +%FT%TZ)  workload=$WORKLOAD  out=$DATA"

arm_args() {
  case "$1" in
    R3) echo "-e @$SC/topology_spread3.yml -e ycsb_preconnect=$PRE3" ;;
    NR) echo "-e @$SC/topology_norepl.yml -e ycsb_preconnect=$PRE1" ;;
  esac
}

for arm in ${ARMS:-R3 NR}; do
  dest="$HERE/$DATA/$arm"
  export SCALEOUT_MODE=deep
  export OUT_ROOT="/tmp/lincheck/hdr_${DATA}_${arm}"
  export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=$ELECTION_TIMEOUT_MS $(arm_args "$arm") -e scaleout_depth=2 $HDR"

  # Clear the controller-side results tree FIRST. collect_results.yml ADDS to
  # /tmp/experiments/<name>/logs/<host>/tmp/redis_logs/ rather than replacing it, so a
  # previous campaign's node logs survive there and migration_window.py reads a TXN_START
  # from the OLD run as this one's first -- that is how a 6.86 s window was reported as
  # 13280 s on 2026-11-24. The ycsb_output_* files on the hosts are cleaned by
  # run_lin_scenario.sh, which also covers the new .hdr interval logs.
  RES=/tmp/experiments/scaleout3to6_lin_healthy
  sudo rm -rf "$RES"

  echo; echo "########## HDR $arm: $(date -u +%T) ##########"
  echo "[hdr] args=$SCALEOUT_EXTRA_ARGS"
  "$SC/run_all.sh" HEALTHY; rc=$?

  sudo rm -rf "$dest"; mkdir -p "$dest"
  lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
  [ -n "$lin" ] && sudo cp -r "$lin" "$dest/lincheck"
  if [ -d "$RES" ]; then sudo cp -r "$RES" "$dest/exp"; else echo "[hdr] WARNING: no exp for $arm"; fi
  sudo chown -R "$(id -un):$(id -gn)" "$dest"
  [ -d "$dest/exp" ] && python3 /users/entall/rd/experiments/tools/migration_window.py "$dest/exp" \
      > "$dest/exp/migration_window.txt" 2>&1
  { echo "arm=$arm rc=$rc"; echo "args=$SCALEOUT_EXTRA_ARGS"; } > "$dest/arm.txt"
  grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1 >> "$dest/arm.txt"
  grep -aE "COLD-EXCLUDED|^  FULL" "$dest/exp/migration_window.txt" 2>/dev/null >> "$dest/arm.txt"
  echo "---- $arm ----"; sed 's/^/[hdr]   /' "$dest/arm.txt"
  # did the percentiles actually land?
  n=$(grep -ch "PercentileLatency" "$dest"/exp/ycsb/*/tmp/ycsb_output_ycsb* 2>/dev/null | paste -sd+ - | bc 2>/dev/null)
  h=$(ls "$dest"/exp/ycsb/*/tmp/ycsb_output_hdr_* 2>/dev/null | wc -l)
  echo "[hdr]   percentile lines=$n   hdr interval logs=$h"
done

echo; echo "[hdr] finished $(date -u +%FT%TZ)"
