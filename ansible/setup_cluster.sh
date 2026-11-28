#!/usr/bin/env bash
# ---------------------------------------------------------------------------
# setup_cluster.sh [--check] [--force] [--stamp-current]
#
# Makes a cluster ready to run experiments: checks every build artifact the
# experiments need and builds ONLY what is missing or OUT OF DATE (each build
# records a hash of its source tree next to the artifact; a source change since
# the last build triggers a rebuild, so runs never use a stale client/server). Safe to run any time; on a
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
#   --stamp-current  record the current source hashes as built, without building
#             (after building by hand, e.g. deploy_redis.sh, so the next run
#             does not rebuild it again)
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
# Derived from $INVENTORY, not hardcoded (2026-11-19). The old default was a literal
# redis0..redis5, so ANY inventory with more hosts silently went unbuilt, unprobed and
# still stamped fresh -- redis6-9 came up with no redis-server, which short-members the
# recipient groups and SIGSEGVs the donor on a NULL queue pair. An explicit REDIS_HOSTS
# still wins. inventory_scale3to6.ini and inventory.ini both derive redis0..redis5, so
# this is a no-op for existing runs.
REDIS_HOSTS="${REDIS_HOSTS:-$(python3 -I "$HERE/inv_hosts.py" "$HERE/$INVENTORY" redis_nodes)}"
YCSB_HOSTS="${YCSB_HOSTS:-ycsb0 ycsb1}"
GO_VERSION="${GO_VERSION:-1.23.4}"
GO_SDK="${GO_SDK:-/users/entall/go-sdk}"
SSH="sudo ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=8 -o BatchMode=yes"
MODE=build; FORCE=0
for a in "$@"; do
  case "$a" in
    --check) MODE=check ;;
    --force) FORCE=1 ;;
    --stamp-current) MODE=stamp ;;
    *) echo "usage: $0 [--check] [--force] [--stamp-current]" >&2; exit 1 ;;
  esac
done

gv() { awk -F': *' -v k="$1" '$1==k {gsub(/"/,"",$2); print $2}' "$HERE/group_vars/all.yml"; }
LOCAL_SETUP=$(gv local_setup_dir); LOCAL_SETUP="${LOCAL_SETUP:-$R/redis_bin}"
REDIS_SERVER="$LOCAL_SETUP/bin/redis-server"
RAFT_SO=$(gv redisraft_module); RAFT_SO="${RAFT_SO:-$R/redisraft/redisraft.so}"
YCSB_DIR=$(gv ycsb_dir); YCSB_DIR="${YCSB_DIR:-/users/entall/ycsb_client}"
WL_DIR="$R/workloads"
LINCHECK="$R/lincheck/lincheck"
# Source hashes (of the controller's tree, the one every build is made from).
src_hash() { (cd "$R" && find "$@" -path '*/target' -prune -o -path '*/build' -prune -o -type f \( -name '*.c' -o -name '*.h' -o -name '*.def' \
  -o -name 'Makefile*' -o -name '*.java' -o -name 'pom.xml' -o -name 'CMakeLists.txt' -o -name '*.go' -o -name 'go.mod' -o -name 'go.sum' \) \
  ! -name release.h -print0 2>/dev/null | sort -z | xargs -0 sha1sum) | sha1sum | cut -c1-16; }
H_REDIS=$(src_hash redis/src)
H_RAFT=$(src_hash redisraft/src redisraft/CMakeLists.txt)
H_YCSB=$(src_hash ycsb_client)
H_LIN=$(src_hash lincheck/main.go lincheck/go.mod lincheck/go.sum)
ST_REDIS="$LOCAL_SETUP/.src_hash"; ST_RAFT="$RAFT_SO.src_hash"; ST_YCSB="$YCSB_DIR/.src_hash"; ST_LIN="$LINCHECK.src_hash"
fresh() { echo "test \"\$(cat '$1' 2>/dev/null)\" = '$2'"; }   # remote test: stamp matches
stamp() { local f="$1" hv="$2" h; shift 2; for h in "$@"; do $SSH "$h" "echo $hv > '$f'" </dev/null || return 1; done; }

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
  m=$(hosts_missing "test -x '$REDIS_SERVER' && $(fresh "$ST_REDIS" "$H_REDIS")" $REDIS_HOSTS | xargs); [ -n "$m" ] && MISSING[redis]="$m"
  m=$(hosts_missing "test -s '$RAFT_SO' && $(fresh "$ST_RAFT" "$H_RAFT")" $REDIS_HOSTS | xargs);       [ -n "$m" ] && MISSING[redisraft]="$m"
  m=$(hosts_missing "test -d '$YCSB_DIR/lib' && test -d '$YCSB_DIR/redis-binding/lib' && $(fresh "$ST_YCSB" "$H_YCSB")" $YCSB_HOSTS | xargs); [ -n "$m" ] && MISSING[ycsb]="$m"
  m=$(hosts_missing "test -s '$WL_DIR/workloada_lin_quick'" $YCSB_HOSTS | xargs); [ -n "$m" ] && MISSING[workloads]="$m"
  { [ -x "$LINCHECK" ] && [ "$(cat "$ST_LIN" 2>/dev/null)" = "$H_LIN" ]; } || MISSING[lincheck]="$(hostname -s)"
  [ ${#MISSING[@]} -eq 0 ]
}
report() {
  local k
  for k in redis redisraft ycsb workloads lincheck; do
    [ -n "${MISSING[$k]:-}" ] && printf '  %-10s missing or out of date on: %s\n' "$k" "${MISSING[$k]}"
  done
}
unreachable() { [[ " ${MISSING[*]:-} " == *"(unreachable)"* ]]; }

if [ "$MODE" = stamp ]; then
  stamp "$ST_REDIS" "$H_REDIS" $REDIS_HOSTS && stamp "$ST_RAFT" "$H_RAFT" $REDIS_HOSTS && stamp "$ST_YCSB" "$H_YCSB" $YCSB_HOSTS \
    && echo "$H_LIN" | sudo tee "$ST_LIN" >/dev/null && say "stamped redis=$H_REDIS redisraft=$H_RAFT ycsb=$H_YCSB lincheck=$H_LIN"
  exit $?
fi
if check_all && [ $FORCE -eq 0 ]; then
  say "cluster ready (redis, redisraft, ycsb, workloads, lincheck present and built from the current source)"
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
  pb tasks/build/build_redis_custom.yml -e redis_variant=custom || return 1
  stamp "$ST_REDIS" "$H_REDIS" $REDIS_HOSTS
}
build_raft() { pb tasks/build/build_redisraft.yml || return 1; stamp "$ST_RAFT" "$H_RAFT" $REDIS_HOSTS; }
build_ycsb() { pb tasks/build/build_ycsb.yml || return 1; stamp "$ST_YCSB" "$H_YCSB" $YCSB_HOSTS; }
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
  sudo install -o root -g root -m 755 "$b/lincheck" "$LINCHECK" && rm -rf "$b" || return 1
  echo "$H_LIN" | sudo tee "$ST_LIN" >/dev/null
}
copy_workloads() {
  local h
  for h in $YCSB_HOSTS; do
    $SSH "$h" "mkdir -p '$WL_DIR'" && sudo rsync -a "$R/ycsb_client/workloads/" "root@$h:$WL_DIR/" || return 1
  done
}

[ -n "${MISSING[redis]:-}" ]     && step "redis-server (rsync src + build on all redis hosts, a few min)" build_redis
[ -n "${MISSING[redisraft]:-}" ] && step "redisraft.so (build + distribute)" build_raft
[ -n "${MISSING[ycsb]:-}" ]      && step "YCSB client (maven build on ycsb hosts, a few min)" build_ycsb
step "workload files -> ycsb hosts" copy_workloads
[ -n "${MISSING[lincheck]:-}" ]  && step "lincheck checker (go build)" build_lincheck

if check_all; then
  say "cluster ready"
  exit 0
fi
say "cluster still NOT ready after setup:"; report
exit 1
