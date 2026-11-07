# Reference-hardware benchmarks (ticket E2-29)

Three scripts, so the reference run can be repeated on any fresh VPS:

| Script | Runs where | Does |
|---|---|---|
| `remote.sh` | laptop | rsyncs `zeno-executor` and `go-zenon` to the server, runs the other two over SSH, fetches the results bundle into `scripts/bench/results/` |
| `provision.sh` | server, as root | installs the pinned Go (default 1.23.12, the toolchain of the shipped binaries), build and measurement tools; writes `hardware.txt` |
| `run-reference.sh` | server | builds, samples CPU steal with `vmstat 1` for the whole run, runs every E2-29 benchmark with `-count 10`, writes raw logs and a median `ns/gas` summary, tars the bundle |

One command from the laptop:

```
scripts/bench/remote.sh root@<ip> ~/.ssh/<key> ~/Development/Projects/zeno/zeno-executor ~/Development/Projects/zenon-network/go-zenon
```

The bundle (`results/<stamp>.tar.gz`) holds `hardware.txt`, `env.txt` (both repos' SHAs, Go and wazero versions), `steal.log`, one `bench-*.txt` per benchmark and `summary.txt`. The analysis (2× rule, pricing, the gas-table and SPEC edits) is done from the bundle, not on the server. Fill in the `provider_note` line of `hardware.txt` with the provider and instance type; the script cannot read them.

Benchmarks run, in order: `BenchmarkCalibrateNsPerGas`, `BenchmarkResultBlobAtBound`, `BenchmarkResultBlobAtTrueBound`, `BenchmarkCompileMissAtBound`, `BenchmarkInstantiateAtCaps`, `BenchmarkCodeStoreReloadAtBound` (plugins/wasm); `BenchmarkAbsentKeyWitness`, `BenchmarkPresentKeyWitness`, `BenchmarkWithdrawals` (internal/batch); `BenchmarkLocalsZeroing`, `BenchmarkLocalsLoopAtBudget`, `BenchmarkControlTransferLoopAtBudget` (plugins/wasm). The last one is the long one: its `MaxInputGas` children take about 20 s per operation on current numbers.
