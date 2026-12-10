# Development

## Building

```
go build ./...
go vet ./...
go test ./...
```

The check that production code uses only the path-native trie API runs in `go test ./...` as `TestOnlyPathNativeTrieAPI` (`internal/state`).

## CI

`.github/workflows/ci.yml` runs on every push to `main` and on every pull request, on Linux and macOS. It checks out this repository at `zeno/zeno-executor` and go-zenon from `GO_ZENON_REPO` at `zenon-network/go-zenon`, the layout the `go.mod` `replace` expects. The go-zenon commit comes from `go.mod`: each job's `pin` step runs `scripts/check-go-zenon.sh --pin`, and the `test` and `vuln` jobs then run the check itself. The workflow runs the three Go commands under [Building](#building), the go-zenon-check self-test, the root suite (`test-root`) and govulncheck (`vuln`).

GitHub CI's `test` job runs as non-root, and its `test-root` job runs the Docker test environment as root. The `test` job's Linux leg runs the key probe's `portable` and `linux` subtests (`TestWorkerCannotReachKey/{FILE,ENV}/{portable,linux}` in `cmd/executor/main_test.go`); the root-only tests (uid separation, cgroup limits, and the probe's `uid separated` subtests) skip there and run instead in the Docker test environment (`docker compose -f docker/compose.test.yml run --build --rm test`, which runs as root). The macOS leg runs the `portable` subtests too; its `linux` and `uid separated` subtests skip there with a named reason, since the `/proc` and ptrace attempts they exercise are Linux-only.

The worker file-mode test across uids (`TestModesUnderUIDSeparation` in `internal/recovery`) is root-only too and runs in the same Docker test environment, as does `TestLinuxWorkerHasNoNetwork` in `internal/workerproc`. So do the gateway's storage-path tests that change an owner (`TestSecureLeaf`, `TestPrepareStorageAncestors`, `TestPrepareStorageSymlinkComponents`, `TestPrepareStorageRefusesForeignLeaf`, `TestOpenFinalRefusesForeignOwner`, `TestOpenFinalRefusesForeignLeaf`). `TestLinuxConfigureRequestsANetworkNamespace` and `TestLoadSignerTurnsNonDumpableBeforeReadingTheKey` run on any Linux, so GitHub CI's Linux leg runs them.

## Dependency on go-zenon

This module requires `github.com/zenon-network/go-zenon`. The module imports these go-zenon packages: `common/trie` (its path-native API), `common/types`, `common/crypto`, `chain/nom`, `vm/constants`, `vm/embedded/definition`, `wallet` and `dp`. The tests also import `common/db` and `vm/embedded/implementation`, which needs cgo, and one cgo-only test checks the executor's copy of the proposer rotation against go-zenon's. go-zenon never imports this module.

`go.mod` replaces the canonical path with a checkout of the [`digitalSloth/go-zenon`](https://github.com/digitalSloth/go-zenon) fork, on a branch carrying the path-native trie API and the Settlement contract:

```
replace github.com/zenon-network/go-zenon => ../../zenon-network/go-zenon
```

The path assumes this repository at `<root>/zeno/zeno-executor` and the fork at `<root>/zenon-network/go-zenon`. CI, the Docker build, the devnet script and the release workflow use the same layout.

The fork's `go.mod` still declares itself `module github.com/zenon-network/go-zenon`, so `go get github.com/digitalSloth/go-zenon@<ref>` fails the module-path check. Moving the pin therefore means editing `go.mod` by hand.

`go.mod` pins the go-zenon commit twice: the `require` line holds the pseudo-version `v0.0.0-<committer time, UTC, yyyymmddhhmmss>-<first 12 hex>`, and the comment `// go-zenon-commit: <40 hex>` above the `replace` holds the full hash, which `actions/checkout` needs. No other file holds the pin.

`scripts/check-go-zenon.sh [--pin | <go-zenon dir>]` exits 0 only when the checkout is at that commit. It refuses a `go.mod` whose two pins disagree, that holds any `replace` other than the go-zenon one (the only line containing `=>` must be the `replace` above, so a block form or a quoted path fails), an executor `vendor` directory, a `HEAD` other than the pin (it prints the two `go.mod` lines that would pin `HEAD`), a tracked file that is modified, flagged assume-unchanged or skip-worktree, or whose raw content differs from its blob in `HEAD` (a clean filter or the stat cache cannot hide an edit), a submodule, and any untracked or ignored file the Go toolchain could compile: a `go.mod` or `go.work`, or a file with a Go, C, C++, Objective-C, assembly, Fortran, SWIG or `.syso` extension, at a path with no component starting with `.`. Other untracked files, such as `docs/*.md` drafts, `build/znnd` and `.pipeline/`, pass. `scripts/check-go-zenon-test.sh` is the check's self-test. The release script, the devnet script, the Docker build stage, the CI `test` and `vuln` jobs and zeno-docs' fixture step run the check, and a plain `go build` or `go test` does not. The checked paths run with `GOENV=off GOWORK=off` and no `GOFLAGS`, so no `go.work`, `-modfile` or `go env -w` setting sends the build to another go-zenon.

To build against another go-zenon commit:

1. Check the commit out at `../../zenon-network/go-zenon`.
2. Run `scripts/check-go-zenon.sh`. It refuses and prints the two `go.mod` lines that pin the checkout's `HEAD`.
3. Set those two lines in `go.mod`.
4. Run `go mod tidy` and the commands under [Building](#building), the root suite, and the devnet suite when non-test go-zenon code changed.
5. Commit as `chore: pin go-zenon <12 hex>`.
6. Push the go-zenon commit to `GO_ZENON_REPO` before pushing this repository.

A go-zenon commit that is not final yet can be tested without a pin commit: edit `go.mod` to the two lines the refusal prints, leave the edit uncommitted, and run the suite. The check reads `go.mod` but never checks this repository's tree. Restore `go.mod` afterwards, or commit it as the pin commit once the go-zenon commit is final.

Once Settlement lands in `zenon-network/go-zenon`, drop the `replace` and require `github.com/zenon-network/go-zenon` at a released version.
