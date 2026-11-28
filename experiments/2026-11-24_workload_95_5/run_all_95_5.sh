#!/usr/bin/env bash
# Both campaigns, in order, one at a time.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
"$HERE/run_crash_95_5.sh"
"$HERE/run_3v5_95_5.sh"
echo "[95/5] ALL CAMPAIGNS DONE $(date -u +%FT%TZ)"
