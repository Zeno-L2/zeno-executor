// Command executor is the executor supervisor, which starts and supervises one worker process
// per configured domain.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/supervisor"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

func main() {
	os.Exit(run())
}

// run loads the supervisor's configuration and key, then runs it until ctx ends or it fails to
// start. It returns the process exit status.
func run() int {
	path := flag.String("config", "", "path to the supervisor configuration file")
	rollback := rollbackFlag{}
	flag.Var(rollback, "rollback-reorg", "<domainId>:<momentumHash>: roll the domain back to the fork parent at its next start while its committed cursor holds this momentum and the node does not; repeatable")
	flag.Parse()

	cfg, err := supervisor.LoadConfig(*path)
	if err != nil {
		log.Printf("executor: %v", err)
		return exitStatus(err)
	}

	key, err := supervisor.LoadSigner(cfg.SubmissionKeySource, cfg.ExecutorAddress)
	if err != nil {
		log.Printf("executor: %v", err)
		return exitStatus(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client := znnd.NewClient(cfg.ZnndEndpoint)
	reader := settlement.NewReader(client)
	ready := func(ctx context.Context) bool {
		check := func() error { return reader.CheckNode(cfg.ConfirmationDepth) }
		return waitForNode(ctx, cfg.ZnndEndpoint, check, supervisor.Policy{}.WithDefaults(), log.Printf)
	}
	sources := supervisor.Sources{
		Momenta:     client,
		Anchors:     settlement.NewAnchorSource(reader, cfg.ConfirmationDepth),
		Assignments: reader,
		Caps:        supervisor.NewCapCache(reader),
		Records:     reader,
		Ready:       ready,
		Node:        client,
	}
	sup := supervisor.New(cfg, key, sources, supervisor.Policy{})
	sup.RollbackReorg(rollback)
	err = sup.Run(ctx)
	if err != nil {
		log.Printf("executor: %v", err)
	}
	return exitStatus(err)
}

// rollbackFlag collects the -rollback-reorg entries by domain.
type rollbackFlag map[uint32][]types.Hash

func (f rollbackFlag) String() string { return "" }

// Set parses one <domainId>:<momentumHash> entry: a decimal uint32,
// then exactly 64 hex characters (types.HexToHash). It skips a hash
// already given for the domain and refuses the next one once the
// domain holds ipc.MaxRollbackHashes.
func (f rollbackFlag) Set(v string) error {
	id, hex, ok := strings.Cut(v, ":")
	if !ok {
		return fmt.Errorf("%q is not <domainId>:<momentumHash>", v)
	}
	domain, err := strconv.ParseUint(id, 10, 32)
	if err != nil {
		return fmt.Errorf("%q is not <domainId>:<momentumHash>: domain id: %w", v, err)
	}
	h, err := types.HexToHash(hex)
	if err != nil {
		return fmt.Errorf("%q is not <domainId>:<momentumHash>: momentum hash: %w", v, err)
	}
	have := f[uint32(domain)]
	if slices.Contains(have, h) {
		return nil
	}
	if len(have) >= ipc.MaxRollbackHashes {
		return fmt.Errorf("%q: domain %d already has %d -rollback-reorg hashes", v, domain, ipc.MaxRollbackHashes)
	}
	f[uint32(domain)] = append(have, h)
	return nil
}

// waitForNode runs check until it returns nil (true) or ctx ends (false), waiting
// p.BackoffMin after the first failure and doubling up to p.BackoffMax. It logs
// each failure through logf. It retries every error, including one wrapping
// recovery.ErrHalted: before any worker starts, an inconsistent node is a reason
// to wait, not to stop. check runs on its own goroutine, so a signal ends the
// wait without waiting for an in-flight request.
func waitForNode(ctx context.Context, endpoint string, check func() error, p supervisor.Policy, logf func(format string, args ...any)) bool {
	delay := p.BackoffMin
	for {
		res := make(chan error, 1)
		go func() { res <- check() }()
		var err error
		select {
		case err = <-res:
		case <-ctx.Done():
			return false
		}
		if err == nil {
			return true
		}

		// The error text comes from the node, so %q escapes any control characters in it.
		if errors.Is(err, recovery.ErrHalted) {
			logf("executor: znnd node at %s returned inconsistent data: %q; retrying in %s", supervisor.RedactEndpoint(endpoint), supervisor.RedactEndpointErr(endpoint, err), delay)
		} else {
			logf("executor: znnd node at %s is unusable: %q; retrying in %s", supervisor.RedactEndpoint(endpoint), supervisor.RedactEndpointErr(endpoint, err), delay)
		}

		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return false
		}
		if delay > p.BackoffMax/2 {
			delay = p.BackoffMax
		} else {
			delay *= 2
		}
	}
}

// exitStatus maps Run's result to the process exit status: ipc.ExitConfig for an error wrapping
// supervisor.ErrConfig, 1 for any other error, 0 for nil.
func exitStatus(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, supervisor.ErrConfig):
		return ipc.ExitConfig
	default:
		return 1
	}
}
