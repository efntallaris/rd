# Environment that points the lincheck / crash harness (ansible/lincheck,
# ansible/crash) at the 3 -> 6 scale-out. Sourced by run_scenario.sh and run_all.sh.
#
# Env: ROUNDS (default 6), SCALEOUT_MODE (sequential|pipelined|parallel|pairwise), CHUNK_SLOTS (57), SCALEOUT_EXTRA_ARGS (more -e flags),
#      DATASET_SNAPSHOT (PROFILE=full only, default ws30m_3to6), plus everything
#      run_lin_scenario.sh takes (PROFILE, WORKLOAD, YCSB_THREADS, ROUNDS, ...).
SCALEOUT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Honour an INVENTORY set by the caller (it used to be assigned unconditionally, so a runner
# that exported inventory_scale3to6_5rep.ini had it silently overwritten here and the
# 5-replica sg4 came up with three nodes -- 2026-11-11).
export INVENTORY="${INVENTORY:-inventory_scale3to6.ini}"
export WORKLOAD_PLAYBOOK=experiments/custom_scaleout_3to6/workload.yml
# Honour a SCENARIOS_ENV set by the caller, same reason as INVENTORY above (2026-11-19):
# it was assigned unconditionally, so a runner exporting a placement-specific scenario
# file had it silently replaced by the default and the crash scenarios then killed the
# wrong instance (S9 kills sg5's leader by hostname, which moves with the topology).
export SCENARIOS_ENV="${SCENARIOS_ENV:-$SCALEOUT_DIR/scenarios.env}"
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
# Pools pre-registered per instance: one per round, plus one spare for the round a
# failover re-ships (see the LANDING-PREREG and follower-ring notes further down).
# The memory guard below lowers this when ROUNDS+1 pools do not fit in RAM.
PREREG_POOLS=$(( ROUNDS + 1 < 8 ? ROUNDS + 1 : 8 ))
# Memory guard (2026-11-09; trims instead of refusing since 2026-11-10). Every
# instance on a recipient host (3 per host) pins PREREG_POOLS landing pools +
# PREREG_POOLS follower pools at start-up, each sized for one round's slots.
# Measured from the start-up log lines (LANDING-PREREG / CHAIN FOLLOWER-PREREG at
# 2730 slots/round): 6509584640 B and 5729419264 B per pool, i.e. ~4.48 MB per slot
# per pool pair, so one pool pair per host (3 instances) costs 3 x slots x 4.48 MB:
#   ROUNDS=1: 34 GiB per pool pair, 2: 17, 3: 11.4, 4: 8.6, 6: 5.7.
# With ROUNDS+1 pools that is ROUNDS=1: ~68 GiB/host (more than the 62.7 GiB hosts
# have: the panel stopped 2026-11-09 runs with "redis3 ran out of memory"),
# 2: ~51, 3: ~46, 4: ~43, 6: ~40 - and the RSS is ~20% above this estimate
# (2026-11-10: ROUNDS=4 measured 17.35 GiB RSS per instance, 52 GiB per host, with
# used_memory 11.6 GiB and fragmentation 1.49), which is what the headroom covers.
# Pre-registration is an optimisation, not a requirement: rdma-landing-prereg-pools
# falls back to registering at the first REGISTER-BLOCK-SLOTS and
# rdma-chain-follower-prereg-pools to registering on the claim, so when ROUNDS+1
# pools do not fit we pre-register as many as do (never fewer than ROUNDS, which is
# exactly what a healthy run claims) instead of refusing to start. A failover then
# pays one registration inside the round: ~0.6 s for a landing pool, and ~0.3-0.7 s
# ON THE FOLLOWER'S MAIN THREAD for a ring pool (in S5 that cost 34% throughput for
# 2 s), so a crash suite that must stay artefact-free wants ROUNDS >= 3 here.
# Still refuse when not even one pool per round fits, instead of taking the hosts
# down mid-start. MEM_HEADROOM_GIB (12): RAM kept for the OS, redis data, ycsb.
# SKIP_MEM_GUARD=1 bypasses the whole check (and keeps ROUNDS+1 pools).
if [ "${SKIP_MEM_GUARD:-0}" != 1 ]; then
  _pool_mib=$(( 3 * SCALEOUT_ROUND_SLOTS * 4483151 / 1048576 ))   # one pool pair on one host
  _mem_kib=$(sudo ssh -o BatchMode=yes -o ConnectTimeout=5 redis3 "awk '/^MemTotal:/ {print \$2}' /proc/meminfo" 2>/dev/null)
  [[ "$_mem_kib" =~ ^[0-9]+$ ]] || _mem_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
  _budget_mib=$(( _mem_kib / 1024 - ${MEM_HEADROOM_GIB:-12} * 1024 ))
  _fit=$(( _budget_mib / _pool_mib ))
  if [ "$_fit" -lt "$PREREG_POOLS" ]; then
    if [ "$_fit" -lt "$ROUNDS" ]; then
      _ok=""
      for _r in 1 2 3 4 5 6 7; do
        _s=$(( (2730 + _r - 1) / _r ))
        [ $(( _r * 3 * _s * 4483151 / 1048576 )) -le "$_budget_mib" ] && { _ok=$_r; break; }
      done
      echo "env.sh: ROUNDS=$ROUNDS needs at least $ROUNDS x $(( _pool_mib / 1024 )) GiB of RDMA pools per recipient" \
           "host, but the budget is $(( _budget_mib / 1024 )) GiB ($(( _mem_kib / 1048576 )) GiB hosts less" \
           "${MEM_HEADROOM_GIB:-12} GiB headroom): redis3-5 would run out of memory during start-up." \
           "Use ROUNDS>=${_ok:-?} (default 6). SKIP_MEM_GUARD=1 to override." >&2
      exit 2
    fi
    echo "env.sh: ROUNDS=$ROUNDS pre-registers $_fit of $PREREG_POOLS pool pairs per instance:" \
         "$(( _fit * _pool_mib / 1024 )) GiB per host instead of $(( PREREG_POOLS * _pool_mib / 1024 )) GiB," \
         "budget $(( _budget_mib / 1024 )) GiB of $(( _mem_kib / 1048576 )) GiB. A healthy run claims exactly" \
         "these $_fit; every failover then registers one pool inside the round (~0.6 s landing, ~0.3-0.7 s on the" \
         "follower's main thread), so the crash scenarios carry that artefact. ROUNDS>=3 keeps the spare pool." >&2
    PREREG_POOLS=$_fit
  fi
  unset _pool_mib _mem_kib _budget_mib _fit _ok _r _s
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
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_landing_prereg_pools=$PREREG_POOLS -e rdma_landing_prereg_slots=$SCALEOUT_ROUND_SLOTS"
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
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_chain_follower_prereg_pools=$PREREG_POOLS"
# Client threads open their connections to every recipient replica at start-up (FIXES_LOG 39).
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e ycsb_preconnect=10.10.1.4:8000,10.10.1.5:8000,10.10.1.6:8000,10.10.1.4:8001,10.10.1.5:8001,10.10.1.6:8001,10.10.1.4:8002,10.10.1.5:8002,10.10.1.6:8002"
# 8 merge threads on the recipient leader (server default 3). 16 merges faster but starves the
# leader's request handling while it runs (dips to ~110k for 0.2 s on 30M); see FIXES_LOG 35, 40.
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_backpatch_pool_size=${MERGE_THREADS:-8}"
EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e rdma_chain_ack_via_raft=yes -e scaleout_mode=${SCALEOUT_MODE:-sequential}"
[ "${PROFILE:-quick}" = "full" ] && EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS -e dataset_snapshot=${DATASET_SNAPSHOT:-ws30m_3to6}"
export EXTRA_ANSIBLE_ARGS="$EXTRA_ANSIBLE_ARGS ${SCALEOUT_EXTRA_ARGS:-}"
