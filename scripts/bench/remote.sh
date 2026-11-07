#!/usr/bin/env bash
# Drive the whole E2-29 run from a laptop: copy the repos to the server, provision it, run the
# benchmarks, fetch the results bundle. Re-runnable; each run gets its own timestamped bundle.
#
#   ./remote.sh root@<ip> ~/.ssh/zeno_bench \
#       ~/Development/Projects/zeno/zeno-executor ~/Development/Projects/zenon-network/go-zenon
#
# Optional env: COUNT (default 10), GO_VERSION (default 1.23.12), WORK (default /opt/zeno-bench),
# SKIP_PROVISION=1 to skip provision.sh on a host already set up.
set -euo pipefail
HOST="${1:?user@host}"; KEY="${2:?ssh private key}"; EXEC="${3:?zeno-executor dir}"; GZ="${4:?go-zenon dir}"
WORK="${WORK:-/opt/zeno-bench}"
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ServerAliveInterval=30 "$HOST")
RS=(rsync -az --delete -e "ssh -i $KEY -o StrictHostKeyChecking=accept-new")
HERE="$(cd "$(dirname "$0")" && pwd)"

echo "== copy repos (working trees as they are, .git included for the SHA record)"
"${SSH[@]}" "mkdir -p $WORK/zeno $WORK/zenon-network"
"${RS[@]}" --exclude '.pipeline' --exclude '.claude' --exclude '.idea' "$EXEC/" "$HOST:$WORK/zeno/zeno-executor/"
"${RS[@]}" --exclude '.idea' "$GZ/" "$HOST:$WORK/zenon-network/go-zenon/"
"${RS[@]}" "$HERE/" "$HOST:$WORK/scripts/"

if [ -z "${SKIP_PROVISION:-}" ]; then
  echo "== provision"
  "${SSH[@]}" "GO_VERSION=${GO_VERSION:-1.23.12} WORK=$WORK bash $WORK/scripts/provision.sh"
fi

echo "== run (this takes 30–90 minutes on a 2 vCPU host; the MaxInputGas shapes are ~20 s per op × COUNT)"
"${SSH[@]}" "COUNT=${COUNT:-10} WORK=$WORK bash $WORK/scripts/run-reference.sh"

echo "== fetch"
LATEST="$("${SSH[@]}" "ls -t $WORK/results/*.tar.gz | head -1")"
mkdir -p "$HERE/results"
scp -i "$KEY" "$HOST:$LATEST" "$HERE/results/"
echo "bundle: $HERE/results/$(basename "$LATEST")"
