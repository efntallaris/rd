# Environment that points the lincheck / crash harness (ansible/lincheck,
# ansible/crash) at the 3 -> 6 scale-out. Sourced by run_scenario.sh and run_all.sh.
#
# Env: ROUNDS (default 6), SCALEOUT_MODE (sequential|pipelined|parallel|pairwise), CHUNK_SLOTS (57), SCALEOUT_EXTRA_ARGS (more -e flags),
#      DATASET_SNAPSHOT (PROFILE=full only, default ws30m_3to6), plus everything
#      run_lin_scenario.sh takes (PROFILE, WORKLOAD, YCSB_THREADS, ROUNDS, ...).
SCALEOUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export INVENTORY=inventory_scale3to6.ini
export WORKLOAD_PLAYBOOK=experiments/custom_scaleout_3to6/workload.yml
export SCENARIOS_ENV="$SCALEOUT_DIR/scenarios.env"
export EXP_PREFIX=scaleout3to6_
export RECIPIENT_LOGS=none
export AQ_TOPOLOGY=/tmp/aq_scaleout_topology.json
export LIN_SLOT_RANGES="0-2729,5461-8190,10922-13651"   # = scaleout_pairs.py plan
# Rounds. A recipient instance registers 8 chain pools (+ up to 8 landing pools on
# the leader), each sized for ONE round's slots, and a recipient host runs three
# instances: about 34 x slots-per-round x 2 MiB per host. One round of 2730 slots
# is > 100 GB and takes the 62 GB hosts down (2026-10-02). 6 rounds of 455 slots
# is ~32 GB. Keep slots-per-round <= 510 and ROUNDS < 8 (pools are not reused).
# 2026-10-20: a recipient instance pre-registers only ROUNDS + 1 follower ring pools
# (CHAIN-WARM + one per round; rdma-chain-follower-prereg-pools) instead of all 8, so
# ROUNDS=4 (683 slots per round) needs ~5 x 1.47 + 4 x 1.7 GB = ~14 GB per instance,
# ~43 GB per host, the same as ROUNDS=6 with 8 follower pools.
export ROUNDS="${ROUNDS:-6}"
# Load (quick profile). run_lin_scenario.sh's defaults (32 threads per client,
# zipfian) leave the servers idle: the clients are the limit and the run shows
# ~95k -> ~125k ops/s. 400 threads per client saturate the leaders before and
# after the scale-out, and uniform keys split every donor's load evenly with
# its recipient: ~155k -> ~305k ops/s (2026-10-03; zipfian + 200 threads gave
# ~148k -> ~258k). NB the YCSB output files hold every status line twice;
# count each second once. workloada_lin_quick_uniform is workloada_lin_quick with
# requestdistribution=uniform; like the other workload files it lives on
# ycsb0/ycsb1 under /users/entall/rd/workloads (not in the repo).
if [ "${PROFILE:-quick}" != "full" ]; then
  export WORKLOAD="${WORKLOAD:-workloada_lin_quick_uniform}"
  export YCSB_THREADS="${YCSB_THREADS:-400}"
fi
if ! [[ "$ROUNDS" =~ ^[1-9][0-9]*$ ]]; then
  echo "env.sh: ROUNDS must be a positive integer (got '$ROUNDS')" >&2; exit 2
fi
SCALEOUT_ROUND_SLOTS=$(( (2730 + ROUNDS - 1) / ROUNDS ))
# Memory guard (2026-11-09). Every instance on a recipient host (3 per host)
# pins min(ROUNDS+1, 8) landing pools + min(ROUNDS+1, 8) follower pools at
# start-up, each sized for one round's slots. Measured from the start-up log
# lines (LANDING-PREREG / CHAIN FOLLOWER-PREREG at 2730 slots/round):
# 6509584640 B and 5729419264 B per pool, i.e. ~4.48 MB per slot per pool pair.
#   ROUNDS=1: ~68 GiB/host (more than the 62.7 GiB hosts have: the panel stopped
#   2026-11-09 runs with "redis3 ran out of memory"), 2: ~51, 3: ~46, 4: ~43, 6: ~40.
# Refuse to start when it can't fit, instead of taking the hosts down mid-start.
# MEM_HEADROOM_GIB (12): RAM kept for the OS, redis data, ycsb. SKIP_MEM_GUARD=1 bypasses.
if [ "${SKIP_MEM_GUARD:-0}" != 1 ]; then
  _pools=$(( ROUNDS + 1 < 8 ? ROUNDS + 1 : 8 ))
  _pin_mib=$(( 3 * _pools * SCALEOUT_ROUND_SLOTS * 4483151 / 1048576 ))
  _mem_kib=$(sudo ssh -o BatchMode=yes -o ConnectTimeout=5 redis3 "awk '/^MemTotal:/ {print \$2}' /proc/meminfo" 2>/dev/null)
  [[ "$_mem_kib" =~ ^[0-9]+$ ]] || _mem_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
  _budget_mib=$(( _mem_kib / 1024 - ${MEM_HEADROOM_GIB:-12} * 1024 ))
  if [ "$_pin_mib" -gt "$_budget_mib" ]; then
    _ok=""
    for _r in 2 3 4 5 6 7; do
      _p=$(( _r + 1 < 8 ? _r + 1 : 8 )); _s=$(( (2730 + _r - 1) / _r ))
      [ $(( 3 * _p * _s * 4483151 / 1048576 )) -le "$_budget_mib" ] && { _ok=$_r; break; }
    done
    echo "env.sh: ROUNDS=$ROUNDS would pin ~$(( _pin_mib / 1024 )) GiB of RDMA pools per recipient host," \
         "but the hosts have $(( _mem_kib / 1048576 )) GiB (budget $(( _budget_mib / 1024 )) GiB after ${MEM_HEADROOM_GIB:-12} GiB headroom):" \
         "redis3-5 would run out of memory during start-up. Use ROUNDS>=${_ok:-?} (default 6)." \
         "SKIP_MEM_GUARD=1 to override." >&2
    exit 2
  fi
  unset _pools _pin_mib _mem_kib _budget_mib _ok _r _p _s
fi
# This replaces run_lin_scenario.sh's default -e flags (prereg sized for 1365
# slots and three donors into one recipient). n_rounds is repeated here because
# run_crash_scenario.sh passes n_rounds=1 and the later -e wins.
EXTRA_ANSIBLE_ARGS="-e @$SCALEOUT_DIR/topology.yml -e n_rounds=$ROUNDS -e rdma_src_prereg_slots=2730"
# Speed (2026-10-03, see README "Migration duration"): one landing pool per round
# registered at start-up (a pool is not reusable, and registering one inside a
# round costs 0.3 s), and 57-slot chunks so the leader -> follower -> tail copies
# follow the donor's copy closely (run_lin_scenario.sh passes 342).
# 2026-11-04: ROUNDS + 1 landing pools, not ROUNDS. A donor failover costs the pair
# an extra session (the lost round is re-shipped), so a crash run opens ROUNDS + 1
# sessions and the last round found no free pool: S2/S7/S9 each paid ~0.6 s of
# ibv_reg_mr inside the round ("landing pool N registered - no free pool to reuse").
# rdma_chain_follower_prereg_pools also budgets ROUNDS + 1, but on its own that was
# NOT enough until 2026-11-05 (see the line below).
# Costs one more pool per INSTANCE (every instance pre-registers, not just leaders):
# ~2.1 GiB x 3 instances = ~6 GiB per host, so ~51 GiB pinned per host at ROUNDS=4.
# Watch LANDING-PREREG at start-up if ROUNDS or slots-per-round go up.
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_landing_prereg_pools=$(( ROUNDS + 1 < 8 ? ROUNDS + 1 : 8 )) -e rdma_landing_prereg_slots=$SCALEOUT_ROUND_SLOTS"
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_transfer_chunk_slots=${CHUNK_SLOTS:-57}"
# Follower ring pools (cluster_rdma_chain.c). Until 2026-11-05 every chain WARM-UP
# session also claimed one, though nothing is ever written to it: the startup
# CHAIN-WARM in every run, and a promoted recipient leader's warm-up. A recipient-
# leader failover then made 7 claims against these 5 (warm, r1, abandoned r2,
# warm-up, re-ship, r3, r4), and rounds 3-4 registered 1.43 GB ON THE FOLLOWER'S MAIN
# THREAD (330 ms each). In S5 that follower was sg4's only quorum partner, so sg4
# stalled and clients lost 34% throughput for 2 s. Warm-ups now claim no pool:
# healthy = ROUNDS claims (one spare), one failover = ROUNDS + 1 (exactly full).
# Two failovers in one migration would still overrun this; grep the follower logs
# for "registered on the main thread".
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_chain_follower_prereg_pools=$(( ROUNDS + 1 < 8 ? ROUNDS + 1 : 8 ))"
# Client threads open their connections to every recipient replica at start-up (FIXES_LOG 39).
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e ycsb_preconnect=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000,10.10.1.4:8001,10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8002,10.10.1.5:8002,10.10.1.6:8002"
# 8 merge threads on the recipient leader (server default 3). 16 merges faster but starves the
# leader's request handling while it runs (dips to ~110k for 0.2 s on 30M); see FIXES_LOG 35, 40.
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_backpatch_pool_size=${MERGE_THREADS:-8}"
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_chain_ack_via_raft=yes -e scaleout_mode=${SCALEOUT_MODE:-sequential}"
[ "${PROFILE:-quick}" = "full" ] && EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e dataset_snapshot=${DATASET_SNAPSHOT:-ws30m_3to6}"
export EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS ${SCALEOUT_EXTRA_ARGS:-}"
