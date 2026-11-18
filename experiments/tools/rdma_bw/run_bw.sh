#!/usr/bin/env bash
# Raw RDMA bandwidth: what the fabric gives, as the ceiling the migration numbers are read against.
#
#   experiments/tools/rdma_bw/run_bw.sh [scenario ...]    (default: WRITE READ WRITE_QP)
#
# One perftest run per pair and message size, connected with rdma_cm (-R) exactly like
# rdma_migration/rdma_server.c, so the device, GID index and MTU are the migration's.
# Nothing here starts or needs redis; it does take /tmp/cluster_in_use, because a
# measurement is only a ceiling if nothing else is on the wire.
#
# Writes the layout the panel already understands:
#   $OUT_ROOT/<SCENARIO>_qna_<ts>/run.log       live log (the dashboard tails it)
#   $OUT_ROOT/<SCENARIO>_qna_<ts>/results.csv   one row per pair and size (+ the pair mean)
#   $OUT_ROOT/<SCENARIO>_qna_<ts>/raw/          the perftest output of every run
#   $OUT_ROOT/summary.txt                       one line per scenario
#
# A scenario PASSes when every measurement ran and the best size reaches BW_PASS_PCT of
# BW_CEILING_GBPS. 25 Gb/s RoCE at MTU 1024 carries ~23.1 Gb/s of payload (measured
# 2026-11-10: 23.14 Gb/s at 2 MiB, the figure ansible/lincheck/FIXES_LOG.md works with).
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export OUT_ROOT="${OUT_ROOT:-/tmp/lincheck/rdmabw_$(date -u +%Y%m%d_%H%M%S)}"
SCENARIOS_ENV="${SCENARIOS_ENV:-$HERE/scenarios.env}"
LOCK=/tmp/cluster_in_use

BW_PAIRS="${BW_PAIRS:-redis0:redis3 redis1:redis4 redis2:redis5}"   # donor:recipient, the pairs of topology.yml
BW_SIZES="${BW_SIZES:-4096 65536 262144 1048576 2097152}"           # last one = one landing block (2 MiB)
BW_DURATION="${BW_DURATION:-5}"                                     # seconds per measurement
BW_MULTI_QPS="${BW_MULTI_QPS:-4}"                                   # QPs for WRITE_QP
BW_PORT="${BW_PORT:-18515}"                                         # first CM port (one per pair)
BW_CEILING_GBPS="${BW_CEILING_GBPS:-auto}"                          # payload line rate of one link; auto = 92.4% of its speed
BW_PASS_PCT="${BW_PASS_PCT:-80}"                                    # PASS when the best size reaches this much of it
BW_NET="${BW_NET:-10.10.1.}"                                        # subnet to use when BW_IFACE is empty
BW_IFACE="${BW_IFACE:-}"                                            # NIC to measure (e.g. ens1f1np1); empty = the one carrying $BW_NET
BW_WARMUP="${BW_WARMUP:-0}"                                         # 1 = perftest --perform_warm_up; see the note in measure()
BW_TIMEOUT_PAD="${BW_TIMEOUT_PAD:-30}"                              # seconds a measurement may take beyond BW_DURATION

SSH=(sudo -n ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5
     -o ControlMaster=auto -o ControlPath=/tmp/.bw_ssh_%h -o ControlPersist=120)
SCEN=("$@")
[ ${#SCEN[@]} -eq 0 ] && SCEN=(WRITE READ WRITE_QP)
mkdir -p "$OUT_ROOT"
HOSTS=$(for p in $BW_PAIRS; do echo "${p%%:*}"; echo "${p##*:}"; done | sort -u | tr '\n' ' ')

if [ -e "$LOCK" ] && ! grep -q "rdma_bw" "$LOCK"; then
  echo "cluster is in use: $(cat "$LOCK")" >&2; exit 1
fi
echo "rdma_bw pid=$$ started $(date -u +%FT%TZ)" > "$LOCK"
cleanup() {
  rm -f "$LOCK"
  local h
  for h in $HOSTS; do
    "${SSH[@]}" "$h" "pkill -x ib_write_bw; pkill -x ib_read_bw; pkill -x ib_send_bw" > /dev/null 2>&1
  done
}
trap cleanup EXIT

RUNLOG=/dev/null
log() { echo "[bw $(date -u +%H:%M:%S)] $*" | tee -a "$RUNLOG"; }
human() { awk -v b="$1" 'BEGIN { if (b >= 1048576) printf "%g MiB", b / 1048576; else if (b >= 1024) printf "%g KiB", b / 1024; else printf "%d B", b }'; }
mbs() { awk -v g="$1" 'BEGIN { printf "%.0f", g * 125 }'; }                     # Gb/s -> MB/s
pct() { awk -v g="$1" -v c="$2" 'BEGIN { printf "%.0f", g / c * 100 }'; }

# Which NIC this run measures, and the address to connect to on it. BW_IFACE names it directly
# (the panel's dropdown sets it); otherwise it is whichever interface carries $BW_NET - on this
# cluster ens1f1np1 (mlx5_3, 25 Gb/s, 10.10.1.0/24), the one the migration runs on.
declare -A IPS IFACES
host_iface() {
  local h=$1
  if [ -z "${IFACES[$h]:-}" ]; then
    if [ -n "$BW_IFACE" ]; then
      IFACES[$h]=$BW_IFACE
    else
      IFACES[$h]=$("${SSH[@]}" "$h" "ip -4 -o addr show | awk -v p='$BW_NET' 'index(\$4, p) == 1 { print \$2; exit }'" 2> /dev/null)
    fi
  fi
  echo "${IFACES[$h]:-}"
}
host_ip() {
  local h=$1 ifc
  if [ -z "${IPS[$h]:-}" ]; then
    ifc=$(host_iface "$h")
    [ -n "$ifc" ] && IPS[$h]=$("${SSH[@]}" "$h" "ip -4 -o addr show dev $ifc 2>/dev/null | awk '{ split(\$4, a, \"/\"); print a[1]; exit }'" 2> /dev/null)
  fi
  echo "${IPS[$h]:-}"
}
link_gbps() {   # the NIC's negotiated speed, in Gb/s
  local h=$1 ifc s
  ifc=$(host_iface "$h")
  s=$("${SSH[@]}" "$h" "cat /sys/class/net/$ifc/speed 2>/dev/null" 2> /dev/null)
  awk -v s="${s:-0}" 'BEGIN { printf "%.1f", s / 1000 }'
}

# perftest is not in the image; install it the way cloudlab_setup.sh installs python3-yaml
ensure_tools() {
  local h miss=0
  for h in $HOSTS; do
    if ! "${SSH[@]}" "$h" "command -v ib_write_bw > /dev/null && command -v ib_read_bw > /dev/null && command -v ib_send_bw > /dev/null" 2> /dev/null; then
      echo "[bw] installing perftest on $h"
      "${SSH[@]}" "$h" "DEBIAN_FRONTEND=noninteractive apt-get install -y -q perftest" > /dev/null 2>&1
      "${SSH[@]}" "$h" "command -v ib_write_bw > /dev/null" 2> /dev/null || { echo "[bw] ERROR: no perftest on $h and apt-get could not install it" >&2; miss=1; }
    fi
    [ -n "$(host_ip "$h")" ] || { echo "[bw] ERROR: $h has no IPv4 address on ${BW_IFACE:-the interface carrying $BW_NET} (is it up?)" >&2; miss=1; }
  done
  return $miss
}

# One measurement: server on the recipient, client on the donor. Average Gb/s on stdout, "" on failure.
# BW_WARMUP: perftest 4.4's --perform_warm_up never returns with small messages (4 KiB hangs
# indefinitely, 2 MiB is fine), and in duration mode it changes nothing measurable - 2 MiB reads
# 23.14 Gb/s either way - so it is off by default. Every run has a deadline on BOTH sides, so one
# bad combination fails its measurement instead of stopping the campaign.
measure() {   # src dst size port rawfile
  local src=$1 dst=$2 size=$3 port=$4 raw=$5 dstip try rc flags="$BW_FLAGS -F --report_gbits"
  local tmo=$((BW_DURATION + BW_TIMEOUT_PAD))
  [ "$BW_WARMUP" = 1 ] && [ "$BW_BIN" != ib_send_bw ] && flags="$flags --perform_warm_up"
  dstip=$(host_ip "$dst")
  for try in 1 2 3; do
    "${SSH[@]}" "$dst" "pkill -x $BW_BIN > /dev/null 2>&1; setsid nohup timeout -k 5 $tmo $BW_BIN -R -s $size -D $BW_DURATION -p $port $flags > /tmp/bw_server_$port.log 2>&1 < /dev/null &" > /dev/null 2>&1
    "${SSH[@]}" "$src" "timeout -k 5 $tmo $BW_BIN -R -s $size -D $BW_DURATION -p $port $flags $dstip" > "$raw" 2>&1
    rc=$?
    if [ "$rc" = 0 ]; then
      awk -v s="$size" '$1 == s && NF >= 5 { print $4; found = 1; exit } END { if (!found) print "" }' "$raw"
      return 0
    fi
    if [ "$rc" = 124 ] || [ "$rc" = 137 ]; then   # the deadline, not a connection problem: do not retry
      { echo "--- no result within ${tmo}s (BW_DURATION + BW_TIMEOUT_PAD), killed ---"
        echo "--- server side ---"; "${SSH[@]}" "$dst" "cat /tmp/bw_server_$port.log" 2>&1; } >> "$raw"
      echo ""
      return 2
    fi
    sleep 1
  done
  { echo "--- client exited $rc on all three tries ---"
    echo "--- server side ---"; "${SSH[@]}" "$dst" "cat /tmp/bw_server_$port.log" 2>&1; } >> "$raw"
  echo ""
  return 1
}

run_scenario() {
  local s=$1 dir ts rc=0 mrc=0 fail=0 best=0 best_size=0 first="" pair src dst size port i raw gbps agg label_pair
  SCENARIO=$s
  BW_CEIL_MULT=1
  # shellcheck disable=SC1090
  source "$SCENARIOS_ENV" || return 2
  ts=$(date -u +%Y%m%d_%H%M%S)
  dir="$OUT_ROOT/${s}_qna_${ts}"
  mkdir -p "$dir/raw"
  RUNLOG="$dir/run.log"
  local npairs=0
  for pair in $BW_PAIRS; do npairs=$((npairs + 1)); done
  # what the fabric can give in this scenario: one link, x2 when both directions are used,
  # x the pair count when every pair runs at once
  local ceil
  ceil=$(awk -v c="$BW_CEILING_GBPS" -v m="$BW_CEIL_MULT" -v n="$npairs" -v p="$BW_MODE" \
         'BEGIN { printf "%.1f", c * m * (p == "parallel" ? n : 1) }')

  log "scenario=$s ($LABEL) verb=$BW_BIN mode=$BW_MODE flags='${BW_FLAGS:-none}'"
  log "nic=$NIC (${LINK_GBPS} Gb/s link) pairs='$BW_PAIRS' sizes='$BW_SIZES' duration=${BW_DURATION}s ceiling=${ceil} Gb/s pass>=${BW_PASS_PCT}%"
  echo "scenario,verb,mode,pair,size_bytes,gb_s,mb_s,pct_of_ceiling" > "$dir/results.csv"

  for size in $BW_SIZES; do
    local sum=0 ok=1 i=0
    local -a jobs=() names=()
    for pair in $BW_PAIRS; do
      src=${pair%%:*}; dst=${pair##*:}; port=$((BW_PORT + i))
      raw="$dir/raw/${s}_${src}-${dst}_${size}.txt"
      if [ "$BW_MODE" = parallel ]; then
        measure "$src" "$dst" "$size" "$port" "$raw" > "$dir/raw/.g_$i" &
        jobs+=("$dir/raw/.g_$i"); names+=("$src->$dst")
      else
        gbps=$(measure "$src" "$dst" "$size" "$port" "$raw"); mrc=$?
        if [ -z "$gbps" ]; then
          fail=1; ok=0
          log "FAIL $src->$dst $(human "$size"): $([ "$mrc" = 2 ] && echo "no result within $((BW_DURATION + BW_TIMEOUT_PAD))s" || echo "perftest failed") (see $raw)"
        else
          log "  $src->$dst $(human "$size"): $gbps Gb/s ($(mbs "$gbps") MB/s, $(pct "$gbps" "$ceil")% of ceiling)"
          echo "$s,$BW_BIN,$BW_MODE,$src->$dst,$size,$gbps,$(mbs "$gbps"),$(pct "$gbps" "$ceil")" >> "$dir/results.csv"
          sum=$(awk -v t="$sum" -v g="$gbps" 'BEGIN { print t + g }')
        fi
      fi
      i=$((i + 1))
    done
    if [ "$BW_MODE" = parallel ]; then
      wait
      for i in "${!jobs[@]}"; do
        gbps=$(cat "${jobs[$i]}" 2> /dev/null); rm -f "${jobs[$i]}"
        if [ -z "$gbps" ]; then
          fail=1; ok=0; log "FAIL ${names[$i]} $(human "$size"): no result (see $dir/raw/)"
          continue
        fi
        log "  ${names[$i]} $(human "$size"): $gbps Gb/s ($(mbs "$gbps") MB/s)"
        echo "$s,$BW_BIN,$BW_MODE,${names[$i]},$size,$gbps,$(mbs "$gbps")," >> "$dir/results.csv"
        sum=$(awk -v t="$sum" -v g="$gbps" 'BEGIN { print t + g }')
      done
    fi
    [ "$ok" = 1 ] || continue
    if [ "$BW_MODE" = parallel ]; then
      agg=$(awk -v t="$sum" 'BEGIN { printf "%.2f", t }'); label_pair="all($npairs)"
    else
      agg=$(awk -v t="$sum" -v n="$npairs" 'BEGIN { printf "%.2f", t / n }'); label_pair="mean($npairs)"
    fi
    echo "$s,$BW_BIN,$BW_MODE,$label_pair,$size,$agg,$(mbs "$agg"),$(pct "$agg" "$ceil")" >> "$dir/results.csv"
    log "$(human "$size") $label_pair: $agg Gb/s ($(mbs "$agg") MB/s) = $(pct "$agg" "$ceil")% of $ceil Gb/s"
    if awk -v a="$agg" -v b="$best" 'BEGIN { exit !(a > b) }'; then best=$agg; best_size=$size; fi
    [ -z "$first" ] && first="$agg Gb/s at $(human "$size")"
  done

  local best_pct ov
  best_pct=$(pct "$best" "$ceil")
  ov=PASS
  [ "$fail" = 1 ] && { ov=FAIL; rc=1; }
  awk -v p="$best_pct" -v t="$BW_PASS_PCT" 'BEGIN { exit !(p < t) }' && { ov=FAIL; rc=1; }
  log "best $best Gb/s ($(mbs "$best") MB/s, ${best_pct}% of $ceil Gb/s) at $(human "$best_size"); smallest size: ${first:-none}"
  log "OVERALL: $ov"
  echo "$(date -u +%FT%TZ) $s q=na rc=$rc OVERALL: $ov | best $best Gb/s ($(mbs "$best") MB/s) at $(human "$best_size")  ${best_pct}% of $ceil Gb/s | $BW_BIN ${BW_FLAGS:--} $BW_MODE nic=$NIC pairs=$npairs sizes=$(echo "$BW_SIZES" | wc -w) warmup=$BW_WARMUP  $dir" >> "$OUT_ROOT/summary.txt"
  RUNLOG=/dev/null
  return $rc
}

echo "[bw $(date -u +%H:%M:%S)] raw RDMA bandwidth: scenarios=${SCEN[*]} out_root=$OUT_ROOT"
ensure_tools || { echo "$(date -u +%FT%TZ) PREFLIGHT FAILED: perftest or the RoCE addresses are missing, no scenario started" | tee -a "$OUT_ROOT/summary.txt" >&2; exit 2; }
NIC=$(host_iface "${BW_PAIRS%%:*}")
LINK_GBPS=$(link_gbps "${BW_PAIRS%%:*}")
if [ "$BW_CEILING_GBPS" = auto ]; then
  # 92.4%: the payload share a RoCE link carries at MTU 1024, measured 2026-11-10 (23.14 of 25 Gb/s)
  BW_CEILING_GBPS=$(awk -v g="$LINK_GBPS" 'BEGIN { printf "%.1f", g * 0.924 }')
  echo "[bw] ceiling ${BW_CEILING_GBPS} Gb/s = 92.4% of the ${LINK_GBPS} Gb/s link on $NIC (BW_CEILING_GBPS to override)"
fi
for h in $HOSTS; do echo "[bw] $h = $(host_ip "$h") on $(host_iface "$h")"; done

worst=0
for s in "${SCEN[@]}"; do
  run_scenario "$s" || worst=$?
done
echo "[bw $(date -u +%H:%M:%S)] done; summary: $OUT_ROOT/summary.txt"
exit $worst
