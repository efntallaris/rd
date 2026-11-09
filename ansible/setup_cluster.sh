#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# setup_cluster.sh [--check] [--force]
#
# Makes a cluster ready to run experiments: checks every build artifact the
# experiments need and builds ONLY what is missing. Safe to run any time; on a
# set-up cluster it is a ~2 s no-op. A fresh CloudLab cluster has none of these,
# and every playbook then fails with "redis-server: No such file or directory".
#
#   artifact                                  where                build
#   redis_bin/bin/redis-server                redis0..5            deploy_redis.sh steps (rsync src, build_redis_custom.yml)
#   redisraft/redisraft.so                    redis0..5            tasks/build/build_redisraft.yml
#   ycsb_client/{lib,redis-binding/lib}       ycsb0, ycsb1         tasks/build/build_ycsb.yml
#   rd/workloads/<workload files>             ycsb0, ycsb1         rsync of rd/ycsb_client/workloads/ (always refreshed)
#   rd/lincheck/lincheck                      this host            go build (Go SDK in ~/go-sdk, downloaded if missing)
#
#   --check   only report; exit 0 if everything is there, 1 if not (no changes)
#   --force   rebuild everything, even what is present
# Env: INVENTORY (default inventory_scale3to6.ini: covers redis0..5 + ycsb0..1),
#      REDIS_HOSTS (redis0..5), YCSB_HOSTS (ycsb0 ycsb1), GO_VERSION (1.23.4)
#
# Called automatically by ansible/lincheck/run_all_lin.sh before every campaign
# (so also by the experiment panel). Log of a build: stdout.
# ---------------------------------------------------------------------------
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
R="$(cd "$HERE/.." && pwd)"
INVENTORY="${INVENTORY:-inventory_scale3to6.ini}"
REDIS_HOSTS="${REDIS_HOSTS:-redis0 redis1 redis2 redis3 redis4 redis5}"
YCSB_HOSTS="${YCSB_HOSTS:-ycsb0 ycsb1}"
GO_VERSION="${GO_VERSION:-1.23.4}"
GO_SDK="${GO_SDK:-/users/entall/go-sdk}"
SSH="sudo ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=8 -o BatchMode=yes"
MODE=build; FORCE=0
for a in "$@"; do
  case "$a" in
    --check) MODE=check ;;
    --force) FORCE=1 ;;
    *) echo "usage: $0 [--check] [--force]" >&2; exit 1 ;;
  esac
done

gv() { awk -F': *' -v k="$1" '$1==k {gsub(/"/,"",$2); print $2}' "$HERE/group_vars/all.yml"; }
LOCAL_SETUP=$(gv local_setup_dir); LOCAL_SETUP="${LOCAL_SETUP:-$R/redis_bin}"
REDIS_SERVER="$LOCAL_SETUP/bin/redis-server"
RAFT_SO=$(gv redisraft_module); RAFT_SO="${RAFT_SO:-$R/redisraft/redisraft.so}"
YCSB_DIR=$(gv ycsb_dir); YCSB_DIR="${YCSB_DIR:-/users/entall/ycsb_client}"
WL_DIR="$R/workloads"
LINCHECK="$R/lincheck/lincheck"

say() { echo "[setup $(date -u +%H:%M:%S)] $*"; }
# hosts_missing <test command> <hosts...>: prints hosts where the test fails
# (unreachable hosts are printed as "<host>(unreachable)").
hosts_missing() {
  local t="$1" h rc; shift
  for h in "$@"; do
    $SSH "$h" "$t" </dev/null >/dev/null 2>&1; rc=$?
    [ $rc -eq 255 ] && echo "$h(unreachable)"
    [ $rc -ne 0 ] && [ $rc -ne 255 ] && echo "$h"
  done
}

declare -A MISSING
check_all() {
  MISSING=()
  local m
  m=$(hosts_missing "test -x '$REDIS_SERVER'" $REDIS_HOSTS | xargs); [ -n "$m" ] && MISSING[redis]="$m"
  m=$(hosts_missing "test -s '$RAFT_SO'" $REDIS_HOSTS | xargs);       [ -n "$m" ] && MISSING[redisraft]="$m"
  m=$(hosts_missing "test -d '$YCSB_DIR/lib' && test -d '$YCSB_DIR/redis-binding/lib'" $YCSB_HOSTS | xargs); [ -n "$m" ] && MISSING[ycsb]="$m"
  m=$(hosts_missing "test -s '$WL_DIR/workloada_lin_quick'" $YCSB_HOSTS | xargs); [ -n "$m" ] && MISSING[workloads]="$m"
  [ -x "$LINCHECK" ] || MISSING[lincheck]="$(hostname -s)"
  [ ${#MISSING[@]} -eq 0 ]
}
report() {
  local k
  for k in redis redisraft ycsb workloads lincheck; do
    [ -n "${MISSING[$k]:-}" ] && printf '  %-10s missing on: %s\n' "$k" "${MISSING[$k]}"
  done
}
unreachable() { [[ " ${MISSING[*]:-} " == *"(unreachable)"* ]]; }

if check_all && [ $FORCE -eq 0 ]; then
  say "cluster ready (redis, redisraft, ycsb, workloads, lincheck present)"
  exit 0
fi
if [ "$MODE" = check ]; then
  say "cluster NOT ready:"; report; exit 1
fi
if unreachable; then
  say "some hosts are unreachable over ssh, cannot set up:"; report; exit 1
fi
[ $FORCE -eq 1 ] && MISSING=([redis]=all [redisraft]=all [ycsb]=all [workloads]=all [lincheck]=all)
say "setting up:"; report
cd "$HERE"
FAILED=0
step() { local name="$1"; shift; say "== $name"; "$@"; local rc=$?; [ $rc -ne 0 ] && { say "!! $name failed (rc=$rc)"; FAILED=1; }; return $rc; }
pb() { sudo ansible-playbook -i "$INVENTORY" "$@" 2>&1 | grep -aE 'fatal|FAILED|error:|ok=|PLAY RECAP' | cut -c1-220; return "${PIPESTATUS[0]}"; }

build_redis() {
  local h
  for h in $REDIS_HOSTS; do
    [ "$h" = "$(hostname -s)" ] && continue
    sudo rsync -a --exclude '*.o' --exclude '*.d' --exclude redis-server --exclude redis-cli --exclude '*.a' --exclude '*.bak*' \
      "$R/redis/src/" "root@$h:$R/redis/src/" || { echo "rsync to $h failed"; return 1; }
  done
  pb tasks/teardown/kill_processes.yml >/dev/null
  pb tasks/build/build_redis_custom.yml -e redis_variant=custom
}
build_lincheck() {
  if [ ! -x "$GO_SDK/bin/go" ]; then
    local t; t=$(mktemp -d)
    say "downloading Go $GO_VERSION to $GO_SDK"
    curl -fsSL -o "$t/go.tgz" "https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz" || return 1
    mkdir -p "$GO_SDK" && tar -C "$GO_SDK" --strip-components=1 -xzf "$t/go.tgz" || return 1
    rm -rf "$t"
  fi
  # The repo is root-owned: build in a temp copy, install with sudo.
  local b; b=$(mktemp -d)
  cp "$R/lincheck/main.go" "$R/lincheck/go.mod" "$R/lincheck/go.sum" "$b/" || return 1
  (cd "$b" && PATH="$GO_SDK/bin:$PATH" GOFLAGS=-mod=mod go build -o lincheck .) || return 1
  sudo install -o root -g root -m 755 "$b/lincheck" "$LINCHECK" && rm -rf "$b"
}
copy_workloads() {
  local h
  for h in $YCSB_HOSTS; do
    $SSH "$h" "mkdir -p '$WL_DIR'" && sudo rsync -a "$R/ycsb_client/workloads/" "root@$h:$WL_DIR/" || return 1
  done
}

[ -n "${MISSING[redis]:-}" ]     && step "redis-server (rsync src + build on all redis hosts, a few min)" build_redis
[ -n "${MISSING[redisraft]:-}" ] && step "redisraft.so (build + distribute)" pb tasks/build/build_redisraft.yml
[ -n "${MISSING[ycsb]:-}" ]      && step "YCSB client (maven build on ycsb hosts, a few min)" pb tasks/build/build_ycsb.yml
step "workload files -> ycsb hosts" copy_workloads
[ -n "${MISSING[lincheck]:-}" ]  && step "lincheck checker (go build)" build_lincheck

if check_all; then
  say "cluster ready"
  exit 0
fi
say "cluster still NOT ready after setup:"; report
exit 1
