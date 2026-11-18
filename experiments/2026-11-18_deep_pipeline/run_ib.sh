#!/usr/bin/env bash
# Is the RDMA link what deep mode saturates?  (2026-11-18)
#
# CPU is already ruled out: per-process CPU in the migration window is the same in both
# modes (peak 17-19% per redis process). ifstat cannot answer this -- RDMA bypasses the
# kernel counters it reads -- so sample the HCA's own counters instead:
#   /sys/class/infiniband/<dev>/ports/1/counters/port_{xmit,rcv}_data,  in 4-BYTE WORDS.
# The migration rides mlx5_3 (25 Gb/s EDR) on every host; the others are sampled too so
# a surprise shows up rather than being assumed away.
#
# One pairwise run and one deep run, same scenario, counters at 10 Hz on all six redis
# hosts. If deep saturates the link, its per-host byte RATE sits at the same ceiling as
# pairwise while taking 4x longer; if it does not, the rate is LOWER and the stall is
# somewhere else (PCIe, QP/completion contention, head-of-line blocking).
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SC=/users/entall/rd/ansible/experiments/custom_scaleout_3to6
HOSTS="redis0 redis1 redis2 redis3 redis4 redis5"
SSH="sudo ssh -o StrictHostKeyChecking=no -o ConnectTimeout=8"

export ROUNDS=4 CHUNK_SLOTS=171 ELECTION_TIMEOUT_MS=500
export PROFILE=quick WORKLOAD=workloada_lin_quick_uniform YCSB_THREADS=400 REPS=1
export SCALEOUT_EXTRA_ARGS="-e raft_election_timeout=500"

start_sampler() {
  for h in $HOSTS; do
    $SSH "$h" 'pkill -f ibcnt_sampler >/dev/null 2>&1; cat > /tmp/ibcnt_sampler.sh <<"S"
for i in $(seq 1 4500); do
  line="$(date +%s.%N)"
  for d in /sys/class/infiniband/*/ports/1/counters; do
    dev=$(basename $(dirname $(dirname $d)))
    line="$line $dev $(cat $d/port_xmit_data 2>/dev/null) $(cat $d/port_rcv_data 2>/dev/null)"
  done
  echo "$line"; sleep 0.1
done
S
      nohup bash /tmp/ibcnt_sampler.sh > /tmp/ibcnt.txt 2>/dev/null &' >/dev/null 2>&1 &
  done
  wait; sleep 1
}
stop_and_fetch() {
  local dest="$1"; mkdir -p "$dest/ib"
  for h in $HOSTS; do
    $SSH "$h" 'pkill -f ibcnt_sampler >/dev/null 2>&1; cat /tmp/ibcnt.txt' > "$dest/ib/$h.txt" 2>/dev/null
  done
}

for arm in P3 D3; do
  tag="IB_${arm}"; dest="$HERE/data/$tag"
  [ -f "$dest/.done" ] && { echo "[ib] skip $tag"; continue; }
  case "$arm" in D*) export SCALEOUT_MODE=deep ;; *) export SCALEOUT_MODE=pairwise ;; esac
  export OUT_ROOT="/tmp/lincheck/ib_${tag}"
  RES=/tmp/experiments/scaleout3to6_lin_healthy
  sudo rm -rf "$RES"
  echo; echo "=================== $tag  mode=$SCALEOUT_MODE  $(date -u +%T) ==================="
  start_sampler
  "$SC/run_all.sh" HEALTHY; rc=$?
  rm -rf "$dest"; mkdir -p "$dest"
  stop_and_fetch "$dest"
  lin=$(ls -1dt "$OUT_ROOT"/HEALTHY_q*_* 2>/dev/null | head -1)
  [ -n "$lin" ] && cp -r "$lin" "$dest/lincheck" 2>/dev/null
  if [ -d "$RES" ]; then sudo cp -r "$RES" "$dest/exp"; sudo chown -R "$(id -un):$(id -gn)" "$dest"; fi
  [ -d "$dest/exp" ] && python3 /users/entall/rd/experiments/tools/migration_window.py "$dest/exp" > "$dest/exp/migration_window.txt" 2>&1
  { echo "mode=$SCALEOUT_MODE rc=$rc"; grep -aE "OVERALL:" "$dest/lincheck/run.log" 2>/dev/null | tail -1;
    grep -aE "COLD-EXCLUDED" "$dest/exp/migration_window.txt" 2>/dev/null; } > "$dest/arm.txt"
  touch "$dest/.done"
  sed 's/^/[ib]   /' "$dest/arm.txt"
  wc -l "$dest"/ib/*.txt | tail -1
done
echo; echo "[ib] done $(date -u +%FT%TZ)"
