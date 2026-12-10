#!/usr/bin/env bash
# Runs the devnet integration test against a freshly wiped go-zenon devnet built from ../../zenon-network/go-zenon,
# the checkout go.mod's replace directive names. The checkout must stay at the commit go.mod pins for
# the whole run: the script refuses a mismatched checkout before it wipes anything, and fails a run
# whose checkout moved before the test ended. The devnet runs as its own Docker Compose project,
# so a wipe removes only that project's containers, network and volumes. The devnet is wiped again
# when the test passes and left running for inspection when it fails. The devnet runs under its own
# image tag, so go-zenon's own devnet image stays as it is.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
zenon=$root/../../zenon-network/go-zenon
project=zeno-executor-devnet

# No go.work, GOFLAGS or go env setting may send the build to another go-zenon.
export GOENV=off GOWORK=off
unset GOFLAGS
"$root/scripts/check-go-zenon.sh" "$zenon"

compose() {
  docker compose -f "$zenon/docker-compose.yml" -f "$root/docker/devnet.override.yml" -p "$project" "$@"
}

# wipe removes this project's containers, network and volumes, and nothing else.
wipe() {
  if [ -z "$project" ]; then
    echo "refusing to remove volumes: no Docker Compose project name" >&2
    exit 1
  fi
  compose down -v
}

wipe
compose up -d --build pillar pillar2 pillar3 rpc observer

status=0
(cd "$root" && go test -tags devnet -count=1 -timeout 120m -v ./internal/devnet/) || status=$?
"$root/scripts/check-go-zenon.sh" "$zenon" || { [ "$status" -ne 0 ] || status=1; }

if [ "$status" -eq 0 ]; then
  wipe
else
  echo "devnet left running for inspection as Docker Compose project $project; the next run of this script wipes it" >&2
fi
exit "$status"
