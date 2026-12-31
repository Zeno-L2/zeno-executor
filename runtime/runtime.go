// Package runtime is the generic, domain-agnostic executor process: it owns the registered
// domain plugins and the per-domain lock, and drives them through Run. Everything
// except the state-transition function is written once here; a domain contributes only
// what domain.Domain requires.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"syscall"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/lease"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

var (
	// ErrConfig marks an invalid Config: a missing or malformed field, rejected before boot.
	ErrConfig = errors.New("runtime: invalid configuration")
	// ErrLocked marks a domain whose worker.lock is already held by another process.
	ErrLocked = errors.New("runtime: domain lock held by another process")
)

// Config is the executor's boot configuration. Every field is validated before the run loop
// starts. Run rejects any missing or malformed value with an error wrapping ErrConfig rather
// than defaulting silently.
type Config struct {
	// DomainID is the execution domain this process serves.
	DomainID uint32
	// ExecutorID is the bonded identity recorded in meta.json and in every batch commitment.
	// It keys no lock.
	ExecutorID string
	// PillarName is the pillar whose executor-set member this executor
	// is. An accepted batch that names it and differs from this
	// executor's batch halts the domain.
	PillarName string
	// StoragePath is the root directory for this process's on-disk state.
	StoragePath string
	// STFSpecHash identifies the state-transition function this build
	// implements. It tags every snapshot, and a snapshot tagged with
	// another value is never loaded.
	STFSpecHash types.Hash
	// ConfirmationDepth is how many momenta behind the frontier are
	// treated as confirmed. It has no default: every configuration
	// field is required and validated, and the depth is the parameter
	// that bounds how deep a reorg may be before it is an L1 fault.
	ConfirmationDepth uint64
	// MaxPendingBatches is how many batches the run lets sit above Settlement's nextBatchId,
	// committed or pending, before it stops sealing and waits for the cursor to advance. It
	// must be at least 1.
	MaxPendingBatches uint64
	// RollbackReorg holds the operator's -rollback-reorg hashes for
	// this domain. Boot rolls back to the fork parent when the
	// committed cursor's momentum hash is one of them and the node no
	// longer holds that momentum. The running loop never reads it.
	RollbackReorg []types.Hash

	// Wired by the binary, not by the operator's configuration file.
	Momenta ledger.MomentumSource
	// Assignments answers Settlement's input assignment for DomainID. An error wrapping
	// recovery.ErrHalted halts Run; any other error is retried as a source outage.
	Assignments ledger.AssignmentSource
	// Configs answers the domain's runtimeConfigs for each momentum
	// that assigns it inputs. An error wrapping recovery.ErrHalted
	// halts Run; any other error is retried as a source outage.
	Configs ledger.ConfigSource
	// Caps answers Settlement's withdrawal caps for DomainID. An error wrapping
	// recovery.ErrHalted halts Run; any other error ends Run at once with
	// recovery.ErrSourceUnavailable, and a restart re-derives from the last commit.
	Caps    ledger.CapSource
	Anchors recovery.AnchorSource
	// Cursor answers Settlement's nextBatchId and accepted entries for DomainID. An error
	// wrapping recovery.ErrHalted halts Run; any other error is retried as a source outage.
	Cursor CursorSource
	// Retry is the bounded-retry schedule; the zero value is the production one.
	Retry recovery.RetryPolicy
	// OnCommit, when set, is called on the loop goroutine after every
	// successful recovery.Commit, with that commit's batch commitments
	// in batch order. The cursor already covers them. The callback
	// calls withdrawals once per batch, in order, and holds one result
	// at a time. An error from withdrawals halts Run unless it wraps
	// recovery.ErrBundleRead, which ends Run unhalted. Any other error
	// ends Run with that error, unhalted, and the batches stay
	// committed.
	OnCommit func(cs []codec.BatchCommitment, withdrawals Withdrawals) error
	// OnRecover, when set, is called on the loop goroutine at boot and
	// after each commit that replaces committed batches. At boot,
	// nextBatchID is the position's NextBatchID (0 when fresh), or,
	// when lower, the lowest id of a replacing commit boot finished
	// before the run reported it. unfinalized is the stored commitment
	// of each batch record boot read above the finalized anchor (each
	// record when no batch has finalized) and of each batch of the last
	// commit, final or not, whose id is below
	// nextBatchID, ascending by batchId, and OnCommit then receives
	// those at or above it. After a replacing commit, nextBatchID is
	// the lowest replaced id, unfinalized is empty, and OnCommit then
	// receives that commit's batches. The callback calls withdrawals
	// once per batch, in order, and holds one result at a time. An
	// error from withdrawals halts Run unless it wraps
	// recovery.ErrBundleRead, which ends Run unhalted. Any other error
	// ends Run with that error, unhalted.
	OnRecover func(nextBatchID uint64, unfinalized []codec.BatchCommitment, withdrawals Withdrawals) error
	// OnProgress, when set, is called on the loop goroutine after each
	// input the driver executes, with its GlobalInputIndex, at each step
	// of a snapshot write or load, with the snapshot's input sequence,
	// and at each step of boot's listing of its directories and batch
	// records, removal of records above its position, read of the
	// accepted entries of records due for deletion, checks of their
	// bundles and deletion of finalized ones, with the input sequence of
	// the position that step works against, and after each stored batch
	// a re-cut reads, with that batch's last input index. It is the
	// worker's liveness signal, so nothing else calls it.
	OnProgress func(globalInputIndex uint64)
}

// Withdrawals returns one batch's L1 withdrawals and burns with their
// proofs, rebuilt from the batch's stored bundle, strictly ascending by
// (inputIndex, outboxIndex). An error wraps recovery.ErrHalted, or
// recovery.ErrBundleRead when the file system failed to read the
// bundle. It is an alias so that a method with this signature fits
// the OnCommit and OnRecover fields without a conversion.
type Withdrawals = func(codec.BatchCommitment) ([]batch.Withdrawal, error)

// CursorSource returns Settlement's nextBatchId for a domain at the confirmed height. An error
// wrapping recovery.ErrHalted halts Run; any other error is retried as a source outage.
type CursorSource interface {
	NextBatchID(domainID uint32) (uint64, error)
	// AcceptedEntries returns the observed nextBatchId and Settlement's accepted entries for
	// consecutive batchIds from `from`, each below that nextBatchId, at most ipc.MaxAcceptedEntries.
	// The list is empty only when from is at or above nextBatchId. An error wrapping
	// recovery.ErrHalted halts Run; any other error is retried as a source outage.
	AcceptedEntries(domainID uint32, from uint64) (uint64, []*definition.BatchEntry, error)
}

func (c Config) validate() error {
	if c.ExecutorID == "" {
		return fmt.Errorf("%w: executorId is required", ErrConfig)
	}
	if _, err := types.ParseAddress(c.ExecutorID); err != nil {
		return fmt.Errorf("%w: executorId %q is not an address: %w", ErrConfig, c.ExecutorID, err)
	}
	if c.PillarName == "" {
		return fmt.Errorf("%w: pillarName is required", ErrConfig)
	}
	if c.StoragePath == "" {
		return fmt.Errorf("%w: storagePath is required", ErrConfig)
	}
	if c.STFSpecHash.IsZero() {
		return fmt.Errorf("%w: stfSpecHash is required", ErrConfig)
	}
	if c.ConfirmationDepth < 1 || c.ConfirmationDepth > recovery.MaxConfirmationDepth {
		return fmt.Errorf("%w: confirmationDepth %d is outside [1, %d] (recovery.MaxConfirmationDepth)", ErrConfig, c.ConfirmationDepth, recovery.MaxConfirmationDepth)
	}
	if c.Momenta == nil {
		return fmt.Errorf("%w: momentum source is required", ErrConfig)
	}
	if c.Assignments == nil {
		return fmt.Errorf("%w: assignment source is required", ErrConfig)
	}
	if c.Configs == nil {
		return fmt.Errorf("%w: runtime config source is required", ErrConfig)
	}
	if c.Caps == nil {
		return fmt.Errorf("%w: withdrawal cap source is required", ErrConfig)
	}
	if c.Anchors == nil {
		return fmt.Errorf("%w: anchor source is required", ErrConfig)
	}
	if c.Cursor == nil {
		return fmt.Errorf("%w: cursor source is required", ErrConfig)
	}
	if c.MaxPendingBatches < 1 {
		return fmt.Errorf("%w: maxPendingBatches must be at least 1", ErrConfig)
	}
	return nil
}

// Runtime hosts one or more registered domain plugins and drives them through Run. Domains
// are registered statically at compile time; there is no dynamic plugin loading.
type Runtime struct {
	cfg     Config
	domains map[uint32]domain.Domain
}

// New creates a Runtime for the given configuration. Register the domains this process
// serves before calling Run.
func New(cfg Config) *Runtime {
	return &Runtime{
		cfg:     cfg,
		domains: make(map[uint32]domain.Domain),
	}
}

// Register binds a plugin to the runtime's configured domain.
func (r *Runtime) Register(d domain.Domain) {
	r.domains[r.cfg.DomainID] = d
}

// Run locks <StoragePath>/<DomainID>/worker.lock for its lifetime,
// boots the recovery machine, and then drives the execution loop
// until ctx is cancelled, shutting down cleanly. A lock already held
// by another process returns an error wrapping ErrLocked before boot.
// Configuration errors wrap ErrConfig. Consistency faults wrap
// recovery.ErrHalted. A source still unavailable after its retry
// budget wraps recovery.ErrSourceUnavailable, and so does a
// withdrawal-cap outage. An OnCommit or OnRecover error is transient
// unless it wraps recovery.ErrHalted, as a withdrawals rebuild failure
// does unless the bundle file could not be read. Any other error, such
// as a failed batch commit, a failed bundle or receipt sidecar write,
// or a bundle the file system failed to read, is transient.
func (r *Runtime) Run(ctx context.Context) error {
	if err := r.cfg.validate(); err != nil {
		return err
	}

	d, ok := r.domains[r.cfg.DomainID]
	if !ok {
		return fmt.Errorf("%w: no domain registered for domainId %d", ErrConfig, r.cfg.DomainID)
	}

	if err := os.MkdirAll(r.cfg.StoragePath, 0o755); err != nil {
		return fmt.Errorf("runtime: create storage path %s: %w", r.cfg.StoragePath, err)
	}

	layout, err := recovery.NewLayout(r.cfg.StoragePath, r.cfg.DomainID)
	if err != nil {
		return fmt.Errorf("runtime: %w", err)
	}

	lock, err := lease.Acquire(filepath.Join(layout.Root, "worker.lock"))
	if err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("%w: %w", ErrLocked, err)
		}
		return fmt.Errorf("runtime: %w", err)
	}
	defer lock.Release()

	bundles, err := recovery.NewBundleStore(layout.Bundles)
	if err != nil {
		return fmt.Errorf("runtime: %w", err)
	}
	receipts, err := recovery.NewReceiptStore(layout.Receipts)
	if err != nil {
		return fmt.Errorf("runtime: %w", err)
	}
	executor, err := types.ParseAddress(r.cfg.ExecutorID)
	if err != nil {
		return fmt.Errorf("runtime: executorId %q is not an address: %w", r.cfg.ExecutorID, err)
	}

	rcfg := recovery.Config{
		Layout:            layout,
		DomainID:          r.cfg.DomainID,
		ExecutorID:        r.cfg.ExecutorID,
		STFSpecHash:       r.cfg.STFSpecHash,
		ConfirmationDepth: r.cfg.ConfirmationDepth,
		Domain:            d,
		Momenta:           r.cfg.Momenta,
		Anchors:           r.cfg.Anchors,
		Accepted:          r.cfg.Cursor,
		Bundles:           bundles,
		Retry:             r.cfg.Retry,
		RollbackReorg:     r.cfg.RollbackReorg,
		OnProgress:        r.cfg.OnProgress,
	}
	ready, err := recovery.Boot(rcfg)
	if err != nil {
		return fmt.Errorf("runtime: boot: %w", err)
	}

	log.Printf("runtime: executor %q registered domain %d (%T), ready at momentum height %d (fresh: %t)",
		r.cfg.ExecutorID, r.cfg.DomainID, d, ready.Position.MomentumHeight, ready.Fresh)

	lp := &loop{cfg: r.cfg, rcfg: rcfg, executor: executor, dom: d, bundles: bundles, receipts: receipts}
	err = lp.run(ctx, ready)

	log.Printf("runtime: shutting down")
	return err
}
