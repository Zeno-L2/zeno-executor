# Running the executor

```
go build -o <dir>/ ./cmd/...
<dir>/executor -config <file>
```

A devnet executor is built with `go build -tags devnet -o <dir>/ ./cmd/...`, so it takes go-zenon's devnet values, the fee epoch length among them, as the devnet node does. Built without the tag, it mispredicts the proposer rotation whenever the devnet has two or more executor-set members. The image builds with the tags in the `GO_BUILD_TAGS` build argument, empty by default, and a devnet image passes `devnet`. A devnet build refuses mainnet. The executor and the gateway exit 78 on `networkName` `"mainnet"` at configuration load, and at start on a node whose frontier momentum carries chain identifier 1, under any `networkName`. A worker exits 78 on a channel configuration that names `"mainnet"`.

`-config` names the supervisor's JSON configuration file. The decoder rejects any field not listed below. `docker/executor.json` is a complete example.

`-rollback-reorg <domainId>:<momentumHash>` (repeatable) rolls that domain back to the fork parent after a reorg deeper than `confirmationDepth` replaced its last committed momentum; see [Reorg deeper than confirmationDepth](#reorg-deeper-than-confirmationdepth). It acts only while the domain's committed cursor holds that momentum. Any other entry is logged and ignored.

| Field | Type | Notes |
|---|---|---|
| `executorAddress` | Zenon address | Required; identifies this executor instance and names the supervisor's own lease file and submission log. |
| `networkName` | string | Required. The supervisor signs no send against a node on another chain: `mainnet` requires the node's frontier momentum to carry chain identifier 1, and any other name requires a chain identifier other than 1. The name is compared exactly. A mismatch is logged as `the node is on another network` and retried with backoff; nothing is signed or recorded. The supervisor also runs this check once at start, after the node answers and before any worker starts, and exits 78 on a mismatch, so no worker runs against a chain-1 node under another name. The check trusts the chain identifier the node reports at start: it catches a misconfigured `networkName` or `znndEndpoint`, not a node or network path that lies. The name also sets the chain id that contracts see and that goes into every contract id, SHA3-256 of `ZENON_WASM_L2:` followed by the name. Every executor and gateway of a network therefore uses the same name: `mainnet`, `testnet` or the name of the devnet; the examples in `docker/` say `devnet`. The check above does not tell `testnet` from a devnet's name. The first accepted batch with a successful deploy decides the name for good. An executor with another one halts at that batch with `does not reproduce Settlement's accepted entry`, and a re-sync halts there again until the name is corrected. |
| `pillarName` | string | Required, non-empty, at most 40 bytes; the pillar whose executor-set member is this executor. |
| `znndEndpoint` | URL | Required; the znnd JSON-RPC endpoint, an absolute `http` or `https` URL. Plain `http` is refused unless the host is a loopback IP address (`127.0.0.0/8` or `::1`) or `allowPlaintextZnndEndpoint` is `true`. The name `localhost` counts as any other name, because the resolver chooses its address: use `http://127.0.0.1:<port>`. The supervisor reads momenta and Settlement state from it, and the workers never see it. The executor recomputes the hash of every momentum and account block it reads and proves every Settlement value against the momentum's state root. It checks no producer signature, so it trusts this node for which chain is canonical: use a node you run. A domain that is more than about 2 days behind needs a node that keeps every state version; see [Exit statuses](#exit-statuses). |
| `allowPlaintextZnndEndpoint` | boolean | Optional, default `false`. `true` accepts a plain `http` `znndEndpoint` whose host is not loopback. Anyone on the network path to that node can then read and rewrite what it returns, and the executor trusts that as it trusts the node. `docker/executor.json` sets it, because Compose reaches the node by its service name. Refused when `networkName` is `mainnet`; a node on chain 1 under any other name stops the executor at start (exit 78). |
| `confirmationDepth` | integer | Required; 1 to 1023. The executor reads a momentum only once it is this many momenta deep, so a reorg that replaces one it read halts the domain; see [Reorg deeper than confirmationDepth](#reorg-deeper-than-confirmationdepth). |
| `maxPendingBatches` | integer | Optional, default 8; 1 to 64. A worker stops sealing batches once this many sit above Settlement's `nextBatchId`, committed or pending, and resumes as the chain accepts them. |
| `allowUnisolatedWorkers` | boolean | Optional, default `false`. `true` starts workers on a host that does not give each one its own uid, cgroup v2 limits and network namespace, or whose cgroup pids limit is too low for the workers. Without it, such a host makes the executor exit 78 before any worker starts; run it as root on Linux with the `memory`, `cpu` and `pids` controllers delegated and the ability to create network namespaces (`CAP_SYS_ADMIN`). See [Isolation](#isolation). Refused when `networkName` is `mainnet`; a node on chain 1 under any other name stops the executor at start (exit 78). |
| `storagePath` | absolute path | Required; see [On-disk layout](storage.md). |
| `submissionKeySource` | object | Required; see [Submission key](#submission-key) below. |
| `workerBinaries` | object | Required, non-empty; maps a runtimeKind ordinal as a decimal string (`"0"` WASM, `"1"` EVM) to the absolute path of the worker binary for domains of that kind; each must be an executable regular file. Before each start the supervisor reads the domain's runtimeKind from its record; a kind with no entry stops that domain in CONFIG_ERROR, and its last exit names the kind. |
| `workers` | array | Required, non-empty; one entry per domain. |
| `workers[].domainId` | integer | Unique within the file; also sets the worker's uid (`10000 + domainId`) when uids are separated. |
| `workers[].stfSpecHash` | 32-byte hex hash | Required. It tags the snapshots in the domain directory. The executor does not compare it with the `stfSpecHash` of the domain record, which Settlement derives anew when the domain's runtimeConfig changes. Keep this value then. With another one, a domain that has a snapshot halts at its next boot, until you set the old one back and restart the executor. A boot that rolls back under `-rollback-reorg` does not halt on it: it deletes every snapshot and batch record and rebuilds the domain from batch 0. |
| `workers[].memoryLimit` | integer, bytes | Required, positive; sets the worker's `GOMEMLIMIT` (90% of this value) and, where enforced, its cgroup `memory.max`. |
| `workers[].cpuLimit` | number, CPUs | Required, 0.01 to 1024; sets the worker's cgroup `cpu.max` where enforced. |

## Submission key

`submissionKeySource.kind` is `FILE`, `ENV` or `KMS`:

- `FILE` (`path`): the file must be a regular file, absolute, with no group or other permission bits, and exactly one hard link, checked by `fstat` on the already-open descriptor, so it cannot be relinked out from under the check. As root on Linux, the supervisor additionally rejects a key owned by a configured worker uid or sitting inside a domain's storage directory.
- `ENV` (`name`): the named variable is read once, then unset, so `os.Environ()` no longer holds it. `/proc/<pid>/environ` still does, for the supervisor's own lifetime: nothing clears a process's own environment block by unsetting a variable. What keeps a worker from reading it there is the non-dumpable flag and, as root, the separate worker uid, not the value being gone.
- `KMS`: not implemented; naming it is a configuration error.

The supervisor turns non-dumpable before it reads the key, from any source, so no process of the same uid can read the key from its memory once it is loaded.

The key is the 32-byte ed25519 seed as 64 hex characters, with no `0x` prefix; surrounding whitespace is trimmed. For a go-zenon wallet account it is `KeyPair.Private.Seed()`, not a mnemonic or a BIP-39 seed. A seed whose address is not `executorAddress` fails boot with exit status 78.

No worker ever receives the key, its source kind, or its path or variable name: a worker's channel `Config` frame carries only its `domainId`, the executor address, its `stfSpecHash`, `confirmationDepth`, `networkName`, `storagePath`, `maxPendingBatches`, `pillarName` and the domain record's `genesisStateRoot`, which the supervisor proves at the confirmed height before each start, and the domain's `-rollback-reorg` hashes.

## Joining a set that has members

Any active pillar registers its executor with `RegisterExecutor` from its block-producing address. The registration applies at once, and no Settlement method removes a member again. In each fee epoch one member submits a domain's batches. While that member does not run, or has not caught up, an input of its turn waits for the Periphery delay `T` ([Submission](submission.md#submission)). Before `SetPeripheryConfig` has set `T`, no other member may step in at all, and the domain stands still until that turn ends. A new member therefore registers last, and only once `getPeripheryConfig` returns a value:

1. Start the executor with its own `executorAddress`, `pillarName` and key. It needs no registration to follow its domains: it rebuilds every accepted batch and submits none.
2. Wait until it has caught up. The line `ready at momentum height <h>` comes before that and does not show it. A gateway beside the executor, with `source` `LOCAL`, does: its `zeno_getHead` reads `OK`, with a `latest.batchId` one below Settlement's `nextBatchId`. Check that the executor still runs, too: that reading stays when it stops, until another batch is accepted.
3. Give the executor address plasma, then register it.

Keep a registered executor running. When another member submits in the fallback, the absent one is left out for the rest of that epoch and the whole next one. Then it gets a turn again, and the wait comes back. In the first `DomainActivationGrace` momentums after a domain's activation no member is left out, and every batch of an absent member's turn waits. Registering another address for the same pillar applies at once, and the old one can submit nothing from then on.

## Isolation

On Linux running as root, each worker gets its own uid (`10000 + domainId`), cgroup v2 memory, CPU and pids limits (`pids.max` 1024, which needs the `memory`, `cpu` and `pids` controllers delegated) and a network namespace of its own with only a loopback interface that is down, so it reaches no network. On any host that does not enforce all three (macOS, Linux without root, root without a delegable cgroup v2, root that cannot create a network namespace), the executor exits 78 unless `allowUnisolatedWorkers` is `true` (refused on `networkName` `mainnet` and on a node on chain 1). The `supervisor: enforcement: limits <on|off>, uids <on|off>, netns <on|off>[: reason]` line names what is enforced and why anything is off. With the opt-in and uids off, a worker runs as the supervisor's user and reaches a `FILE` key that user can read; with limits off, a descendant a worker leaves can outlive it. As root, the executor refuses a worker uid or gid (`10000 + domainId`) that names an account or group on the host. That check runs once, at start; a `CGO_ENABLED=0` build (the `Dockerfile`'s) reads only `/etc/passwd` and `/etc/group`, and a cgo build asks NSS, so a host whose accounts come from NSS (LDAP, SSSD, FreeIPA) needs a cgo build. The check sees accounts only, so reserve `10000 + domainId` on the whole host: no container may run as that uid without user-namespace remapping, and no `/etc/subuid` or `/etc/subgid` range may include it. One host runs at most one supervisor serving a given domain under uid separation, because both would run that domain's workers as the same uid.

The supervisor and every worker leaf share the delegated cgroup's `pids.max`, so it must allow at least 1024 per worker plus 256 for the supervisor (1280 for one worker). As root with limits on, the executor reads `pids.max` in its delegated cgroup at start and exits 78 when it is a number below that, unless `allowUnisolatedWorkers` is `true` (refused on `networkName` `mainnet` and on a node on chain 1). Raise it with Compose's `pids_limit` or systemd's `TasksMax`; the shipped `docker-compose.yml` sets 1536. A lower limit on an ancestor cgroup is not checked and must meet the same rule.

The lease `<storagePath>/supervisor/<executorAddress>.lock` stops a second copy of one executor identity on the same host and `storagePath` only. Copies on other hosts or paths both run: they produce the same commitments and Settlement accepts one, and a copy on another build halts when Settlement's entry differs from its own commitment. Run one copy of each identity.

## Exit statuses

A worker's exit status, from `internal/ipc/exit.go`, drives the supervisor's restart decision. Before each start the supervisor proves the domain record at the confirmed height. The last three rows are outcomes of that read; no worker starts in any of them.

| Status | Meaning | Supervisor's action |
|---|---|---|
| 0 | clean exit | Treated the same as any other unexpected exit: a counted failure. A run that committed a new batch or stayed up for `StableAfter` (see Liveness) first sets the count to 0, so it counts as the first. Restarted with backoff, or HALTED after 5 consecutive failures without progress (a crash loop). |
| 1 | worker error (among them a failed write of a batch's bundle, receipt sidecar or commit, or a failed read of a stored bundle), or a broken supervisor channel | Same as 0. |
| 2 (or any other code) | anything not listed below | Same as 0. |
| 3 (`ipc.ExitHalted`) | consistency fault | HALTED; never restarted. |
| 75 (`ipc.ExitTempFail`) | source unavailable, or the domain lock is already held | Restarted with backoff; not counted toward the crash loop. |
| 78 (`ipc.ExitConfig`) | the worker rejected its configuration, including a plugin whose genesis root differs from the domain record's `genesisStateRoot` (it logs both roots) | CONFIG_ERROR; never restarted. |
| killed by a signal | a liveness timeout, a malformed frame, a withdrawal store write failure, an OOM kill, or (during shutdown) the supervisor's own SIGTERM/SIGKILL | Same bucket as 0/1/2, except that a liveness kill never resets the count by running long, and during the supervisor's own shutdown the worker simply stops. |
| no worker started | the start read failed, or the domain is not registered at the confirmed height | Restarted with backoff; not counted toward the crash loop. |
| no worker started | the start read's proof does not verify | HALTED; never restarted. |
| no worker started | the domain's runtimeConfig fails Settlement's bounds, or its max_outbox_per_execution is above 255, which this build does not serve, or `workerBinaries` has no entry for its runtimeKind (the last exit names the kind) | CONFIG_ERROR; never restarted. |

A worker that reports a batch whose commitment differs from the one the supervisor already holds for that batchId, without retracting it first, is a consistency fault for that domain: it is killed and HALTED, never restarted, and its last exit reads "consistency fault". Other domains continue.

For each momentum that assigns a domain inputs, the supervisor proves the domain's runtimeConfig at that momentum and at the one below it, and the worker runs each input under the runtimeConfig Settlement held at its receive. A served runtimeConfig that fails Settlement's bounds, or whose max_outbox_per_execution is above 255, ends the run with status 3: the domain is HALTED, with no consistency fault.

The supervisor proves these values, and which inputs a momentum assigns, at the heights the worker executes. A `znnd` node proves a value only at a state version it still holds, which by default are those of about the last 2 days. A domain that is further behind, because its `storagePath` is empty or its executor was stopped for longer, needs a node that keeps every version (`StateTreeArchive = true`). On another node its worker exits 75 and is restarted with backoff without end, and its exit line says that the node no longer holds that state version.

## Reorg deeper than confirmationDepth

The executor reads a momentum only once it is `confirmationDepth` momenta below the node's frontier, so a reorg that replaces a momentum it read is deeper than `confirmationDepth`. The executor never rolls back on its own: the worker exits with status 3, the domain is HALTED, and the worker's log names `reorg deeper than confirmationDepth`.

1. Check the node. Compare its momentum at the height the halt names with a node you trust. If your node is on the wrong chain, fix or replace it, then restart the executor.
2. If the chain did reorg, restart the executor. A domain whose last committed momentum the reorg left in place resumes from it on the new chain, and a domain with no commit yet re-derives from genesis.
3. A domain whose last committed momentum the reorg replaced halts again at boot. The halt names the cursor's height and hash, the node's hash at that height, the fork parent's height and the entry to pass, `-rollback-reorg <domainId>:<momentumHash>`. Start the executor with that entry, one per halted domain. Each such domain rolls back to its newest snapshot at or below the fork parent and re-derives forward on the new chain.

An entry acts only while the domain's committed cursor holds that exact momentum. After the rollback the entry no longer matches, and each start logs one line for it. Remove the flag once the domain has committed past the rollback, because the entry acts again if the cursor ever returns to that momentum. An entry for a domain that is not configured is logged and ignored too.

The rollback refuses one case. A fork below every momentum the domain still has a record of (its last `confirmationDepth` + 1 committed momenta) halts at boot, with or without an entry, naming `every momentum height this executor still has a record of`: stop the executor, remove the domain directory `<storagePath>/<domainId>` and re-sync. A node behind the domain's last committed momentum ends the start as unavailable (status 75); the supervisor restarts the worker with the same entries, and the rollback runs once the node catches up.

If the reorg also moved Settlement's `nextBatchId` back, follow [Submission](submission.md#submission) for the submission log too.

## A withdrawal Settlement keeps rejecting

The supervisor stops relaying a withdrawal after Settlement rejects it 5 consecutive times, and logs `supervisor: domain <d> ERROR: Settlement rejected the relay of batch <b> withdrawal <outboxId> 5 consecutive times ...`. The submission log holds each rejected outcome; see [Withdrawals](submission.md#withdrawals).

A withdrawal that Settlement keeps rejecting and nobody registers keeps its batch's file indefinitely, and each restart spends up to 5 rejected relays on it before that domain's later batches are relayed. Anyone can still relay it with the gateway's outbox proof, the recipient included. Once Settlement records it as registered, the next restart deletes the file.

## Liveness

The worker sends the supervisor a progress frame after every input it executes, after every 8 MiB of a snapshot it writes at a commit or loads at boot or a rollback, after every 4,096 batch records it reads or deletes at boot, and after every 4,096 entries of a directory it lists at boot, so neither a large state nor a long batch history makes those stretches silent. The supervisor kills a worker that sends no frame for `Liveness`, 10 minutes by default. Time the supervisor spends handling a frame before it starts its reply, including its own node calls, does not count; time spent writing a reply the worker does not read does. The supervisor handles at most 100 of a worker's requests and batch reports a second, after a burst of 100, and holds a frame over that rate; the hold is the supervisor's time, like its node calls. The bound counts frames, and each frame's own cost is bounded separately (a `MomentaRequest`, for example, by the per-request momenta cap). A worker catching up from an empty domain directory therefore reads at most about 100 Settlement-bearing momenta a second, and about 50 when each carries the domain's inputs. For each domain, `Liveness` is at least 100 ns per unit of the highest `max_input_gas` among the domain's runtimeConfig at the start and every runtimeConfig the supervisor has served it since the executor started (10 s at the Phase 1 value of 10^8), divided by the worker's `cpuLimit` when that is below 1, so one input within its gas never trips it. The supervisor logs a domain's `Liveness` when it exceeds the default. A run that commits inputs beyond any committed before resets the failure count. So does a run that stays up for `StableAfter`, 20 minutes by default and always longer than `Liveness`, unless a liveness kill ended it. A worker that hangs on every run is therefore HALTED as a crash loop after 5 liveness kills, with the last exit "liveness timeout".

The executor and every `workerBinaries` entry must come from the same build. A supervisor and a worker from different builds can disagree on the frames they exchange, and a frame the supervisor does not know ends the run as a malformed message.

The supervisor itself exits 0 on a clean shutdown, a signal during the start-up frontier read included, 2 on a command-line flag it does not know or cannot parse, 1 on any other failure to run, a failed frontier read right after the node answers included, and 78 (`ipc.ExitConfig`) on an invalid configuration or submission key, on a node whose chain is not the one `networkName` names, on a host that does not isolate workers, or whose cgroup pids limit is too low, without `allowUnisolatedWorkers`.
