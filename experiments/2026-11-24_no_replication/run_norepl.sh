#!/usr/bin/env bash
# One fault-free 3 -> 6 scale-out with NO REPLICATION (2026-11-24).
#
# WHAT THIS IS FOR. Every committed result runs 3 nodes per shardgroup, so a migrated
# round is done only once the recipient leader has forwarded it down the chain and a
# majority holds it. This run uses topology_norepl.yml -- ONE node per shardgroup --
# so the migration is only
#       donor RDMA copy  ->  recipient merge  ->  index update  ->  RECP_DURABLE
# and the gap against the 3-replica deep HEALTHY run of 2026-11-20
# (experiments/2026-11-19_link_disjoint/crash_deep/HEALTHY, 7.09 s) is the cost
# replication adds. Everything else is held fixed on purpose:
#     deep schedule at depth 2, ROUNDS=4, CHUNK_SLOTS=171, election timeout 500 ms,
#     workloada_lin_quick_uniform (50/50), 400 YCSB threads, 300k records, 90 s cap,
#     inventory_scale3to6_spread.ini, 8 merge threads, same prereg-pool sizing.
# So the single variable is the replication factor.
#
# ONLY HEALTHY. The crash scenarios kill a node; with one node per group that is not
# a fault to recover from, it is the permanent loss of a shard. S1/S2/S5/S10/S11/S12
# are meaningless here and are deliberately NOT run.
#
# PRECONNECT. env.sh hardcodes nine recipient endpoints (three ports on redis3/4/5).
# Here each recipient group is one node, so the client must warm exactly three
# sockets or it dials dead ones -- REPRODUCE.md 2.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1
export INVENTORY=inventory_scale3to6_spread.ini
export SCENARIOS_ENV="$SC/scenarios_spread.env"

# redis3=10.10.1.4 (sg4:8000), redis6=10.10.1.7 (sg5:8001), redis9=10.10.1.10 (sg6:8002)
PRE1=10.10.1.4:8000,10.10.1.7:8001,10.10.1.10:8002

# ONE campaign at a time. run_all_lin.sh's lock only refuses a holder whose name lacks
# "lincheck", so a second lincheck campaign would overwrite this one's lock and both
# would corrupt each other. Wait it out instead.
for i in $(seq 1 240); do
  n=$(ps -eo cmd --no-headers | grep -cE "run_all[_]lin|run_lin[_]scenario")
  [ "$n" -eq 0 ] && [ ! -f /tmp/cluster_in_use ] && break
  sleep 15
done
echo "[norepl] cluster free at $(date -u +%FT%TZ)"

mode=deep
dest="$HERE/norepl_${mode}"; mkdir -p "$dest"
export SCALEOUT_MODE=$mode
export OUT_ROOT=/tmp/lincheck/norepl_${mode}
DEPTH=""; [ "$mode" = deep ] && DEPTH=" -e scaleout_depth=2"
export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=$ELECTION_TIMEOUT_MS -e @$SC/topology_norepl.yml -e ycsb_preconnect=$PRE1$DEPTH"

# Clear the controller-side results tree FIRST (as experiments/2026-11-19_link_disjoint/run.sh
# does). collect_results.yml ADDS to /tmp/experiments/<name>/logs/<host>/tmp/redis_logs/ rather
# than replacing it, so a previous campaign's node logs survive there even though
# teardown/clean_runtime.yml wipes /tmp/redis_logs on the hosts themselves. Leaving them in
# place mixed 14 logs of the 95/5 run of 10:02 in with this run's 6 and migration_window.py
# then read a TXN_START from the OLD run as this one's first: FULL came out as 13280 s instead
# of 7 s, which is the number plot_scaleout_ycsb.py puts in the panel title (2026-11-24).
RES=/tmp/experiments/scaleout3to6_lin_healthy
sudo rm -rf "$RES"

echo; echo "########## NO-REPLICATION HEALTHY: mode=$mode  $(date -u +%T) ##########"
echo "[norepl] topology=topology_norepl.yml (1 node per shardgroup)  preconnect=$PRE1"
"$SC/run_all.sh" HEALTHY

lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
sudo rm -rf "$dest/HEALTHY"; sudo mkdir -p "$dest/HEALTHY"
[ -d /tmp/experiments/scaleout3to6_lin_healthy ] && sudo cp -r /tmp/experiments/scaleout3to6_lin_healthy "$dest/HEALTHY/exp"
[ -n "$lin" ] && sudo cp -r "$lin" "$dest/HEALTHY/lincheck"
sudo chown -R "$(id -un):$(id -gn)" "$dest/HEALTHY"
cp "$OUT_ROOT/summary.txt" "$dest/summary.txt" 2>/dev/null

echo "---- summary ----"; cat "$dest/summary.txt" 2>/dev/null
echo; echo "[norepl] finished $(date -u +%FT%TZ)"
