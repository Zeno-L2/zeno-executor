#!/usr/bin/env bash
# Run the E2-29 reference-hardware gas calibration. Run on the server after provision.sh.
#
#   COUNT=10 ./run-reference.sh
#
# Expects $WORK/zeno/zeno-executor and $WORK/zenon-network/go-zenon (so the executor's
# `replace ../../zenon-network/go-zenon` resolves). Writes everything to $WORK/results/<stamp>/
# and tars it to $WORK/results/<stamp>.tar.gz:
#   hardware.txt, env.txt (git SHAs, go version, wazero pin), steal.log (vmstat 1 for the run),
#   bench-<package>-<name>.txt (raw `go test -bench` output), summary.txt (ns/gas per benchmark).
set -euo pipefail
export PATH=$PATH:/usr/local/go/bin
WORK="${WORK:-/opt/zeno-bench}"
COUNT="${COUNT:-10}"
EXEC="$WORK/zeno/zeno-executor"
GZ="$WORK/zenon-network/go-zenon"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="$WORK/results/$STAMP"
mkdir -p "$OUT"

[ -d "$EXEC" ] || { echo "missing $EXEC"; exit 1; }
[ -d "$GZ" ]   || { echo "missing $GZ"; exit 1; }

log() { printf '\n== %s\n' "$*" | tee -a "$OUT/run.log"; }

cp "$WORK/hardware.txt" "$OUT/" 2>/dev/null || true
{
  echo "zeno-executor: $(git -C "$EXEC" rev-parse HEAD) ($(git -C "$EXEC" branch --show-current 2>/dev/null)) dirty=$(git -C "$EXEC" status --porcelain | wc -l)"
  echo "go-zenon: $(git -C "$GZ" rev-parse HEAD) ($(git -C "$GZ" branch --show-current 2>/dev/null)) dirty=$(git -C "$GZ" status --porcelain | wc -l)"
  echo "go: $(go version)"
  echo "wazero: $(grep tetratelabs/wazero "$EXEC/go.mod" | awk '{print $2}')"
  echo "GOMAXPROCS: ${GOMAXPROCS:-default}  nproc: $(nproc)  count: $COUNT"
  echo "started: $(date -u +%FT%TZ)"
} | tee "$OUT/env.txt"

log "warm module cache and build"
( cd "$EXEC" && GOFLAGS=-mod=mod go build ./... && go vet ./plugins/wasm ./internal/batch ) 2>&1 | tee -a "$OUT/run.log"

log "steal sampler"
vmstat 1 > "$OUT/steal.log" 2>&1 &
VMSTAT=$!
trap 'kill $VMSTAT 2>/dev/null || true' EXIT

bench() { # pkg name
  local pkg="$1" name="$2"
  local file="$OUT/bench-$(echo "$pkg" | tr '/' '-')-$name.txt"
  log "$pkg $name"
  ( cd "$EXEC" && GOFLAGS=-mod=mod go test "./$pkg" -run '^$' -bench "^${name}\$" -count "$COUNT" -benchmem -timeout 6h ) 2>&1 | tee "$file" | grep -E '^(Benchmark|ok|FAIL|---)' | tail -40
}

# Order: calibration first, then the OD-4/OD-5 set, then locals, then control transfer (the long one).
bench plugins/wasm BenchmarkCalibrateNsPerGas
bench plugins/wasm BenchmarkResultBlobAtBound
bench plugins/wasm BenchmarkResultBlobAtTrueBound
bench plugins/wasm BenchmarkCompileMissAtBound
bench plugins/wasm BenchmarkInstantiateAtCaps
bench plugins/wasm BenchmarkCodeStoreReloadAtBound
bench internal/batch BenchmarkAbsentKeyWitness
bench internal/batch BenchmarkPresentKeyWitness
bench internal/batch BenchmarkWithdrawals
bench plugins/wasm BenchmarkLocalsZeroing
bench plugins/wasm BenchmarkLocalsLoopAtBudget
bench plugins/wasm BenchmarkControlTransferLoopAtBudget

kill $VMSTAT 2>/dev/null || true
echo "finished: $(date -u +%FT%TZ)" >> "$OUT/env.txt"

log "summary (median ns/gas per sub-benchmark, from the raw logs)"
python3 - "$OUT" <<'PY' | tee "$OUT/summary.txt"
import glob, re, statistics, sys
out = sys.argv[1]
vals = {}
for f in sorted(glob.glob(out + "/bench-*.txt")):
    for line in open(f):
        if not line.startswith("Benchmark"): continue
        parts = line.split()
        if "ns/gas" in parts:
            vals.setdefault(parts[0], []).append(float(parts[parts.index("ns/gas") - 1]))
        elif "ns/op" in parts:
            vals.setdefault(parts[0] + " [ns/op]", []).append(float(parts[parts.index("ns/op") - 1]))
for name in sorted(vals):
    v = sorted(vals[name])
    print(f"{name:<90} median {statistics.median(v):>12.3f}  n={len(v):<3} min {v[0]:.3f} max {v[-1]:.3f}")
steal = []
for line in open(out + "/steal.log"):
    p = line.split()
    if len(p) >= 17 and p[0].isdigit(): steal.append(float(p[16]))
if steal:
    print(f"cpu steal: avg {statistics.mean(steal):.2f}%  max {max(steal):.0f}%  over {len(steal)} samples")
PY

tar -C "$WORK/results" -czf "$WORK/results/$STAMP.tar.gz" "$STAMP"
log "results: $WORK/results/$STAMP.tar.gz"
