package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/batch"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// pollInterval is how long the loop waits when the follower has nothing further: it advances
// only as the confirmation frontier moves.
const pollInterval = time.Second

// commitInputInterval is how many inputs commitBoundary lets through before it forces a commit
// boundary. Sixteen full-cap batches; a crash re-derives at most that many inputs plus one
// momentum's remainder. A package-level variable so this package's tests can lower it.
var commitInputInterval = 1024

// commitBoundary wraps the follower as the driver's input source and reports the source drained
// at the first momentum boundary after commitInputInterval inputs, which closes the open batch
// there and makes it committable. Without it a saturated domain, and every initial catch-up from
// height 1, would run for thousands of momenta before the follower's buffer happened to be empty
// at a batch boundary, holding every BatchRecord since boot in memory and losing all of it to a
// crash. A momentum boundary is where the follower reports a Checkpoint, and firing there is what
// keeps the closed batch a safe boundary: nothing is buffered, and the driver carries nothing,
// because a carry closes the batch before the wrapper is asked again.
//
// A fire can land on a call where the driver has accumulated nothing: the driver closes a batch
// at MaxBatchInputs without asking the source again, so when the last input of a batch is also
// the interval's last and the last buffered input of its momentum, the next NextBatch asks the
// wrapper first and gets ok == false with nothing accumulated. Nothing is lost — that batch
// closed at a safe boundary and the commit step already took it — and the cost is one
// pollInterval before the loop asks again.
//
// stop forces the same boundary as the interval does, at the next checkpoint. The loop sets it
// while the batches above Settlement's nextBatchId have reached MaxPendingBatches and clears it
// once the cursor shows room.
//
// While align is set the loop is building a batch Settlement already accepted, which closes only
// at its accepted lastInputSeq; a fire could not close it and would only cost a pollInterval
// sleep, so Next never reports the source drained. delivered keeps counting, so the first batch
// after the aligned stretch fires at the next checkpoint.
type commitBoundary struct {
	follower  *ledger.Follower
	delivered int
	stop      bool
	align     bool
}

func (s *commitBoundary) Next() (ledger.Input, bool, error) {
	if !s.align && (s.stop || s.delivered >= commitInputInterval) {
		if _, ok := s.follower.Checkpoint(); ok {
			s.delivered = 0
			return ledger.Input{}, false, nil
		}
	}
	in, ok, err := s.follower.Next()
	if ok {
		s.delivered++
	}
	return in, ok, err
}

// loop is the execution loop's state. pos and fresh mirror the last durable position: they come
// from Ready at boot, from every successful Commit, and from every Rollback's Ready.
type loop struct {
	cfg      Config
	rcfg     recovery.Config
	executor types.Address
	dom      domain.Domain
	bundles  *recovery.BundleStore
	receipts *recovery.ReceiptStore

	store    *state.Store
	follower *ledger.Follower
	driver   *batch.Driver
	boundary *commitBoundary

	// chainNext is the highest Settlement nextBatchId the loop has read, 0 before any read.
	chainNext uint64

	// accepted holds Settlement's accepted entries for consecutive batchIds starting at the next
	// batch to build, all below chainNext. recheck is set at each (re)start and after an aligned
	// batch is consumed, so an empty window is refetched only then.
	accepted []*definition.BatchEntry
	recheck  bool

	pos   recovery.Position
	fresh bool
	// pending holds the commitments of batches built since the last commit.
	pending []codec.BatchCommitment

	anchor     recovery.Anchor
	haveAnchor bool
	verify     bool
}

func halt(err error) error {
	if err == nil || errors.Is(err, recovery.ErrHalted) {
		return err
	}
	return fmt.Errorf("%w: %w", recovery.ErrHalted, err)
}

// sleep waits d, and reports false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// build wires the follower, commit boundary and driver at a ready position.
func (l *loop) build(rdy recovery.Ready) error {
	if pr, ok := l.dom.(domain.Pruner); ok {
		if err := pr.Rewind(rdy.Position.LastInputSeq, rdy.Fresh); err != nil {
			return fmt.Errorf("runtime: rewind domain store: %w", err)
		}
	}
	startHeight, startOrdinal := uint64(1), uint64(0)
	if !rdy.Fresh {
		startHeight, startOrdinal = rdy.Position.MomentumHeight+1, rdy.Position.NextOrdinal
	}
	follower, err := ledger.New(ledger.Config{
		DomainID:          l.cfg.DomainID,
		ConfirmationDepth: l.cfg.ConfirmationDepth,
		StartHeight:       startHeight,
		StartOrdinal:      startOrdinal,
		MaxBufferedInputs: commitInputInterval,
		Source:            l.cfg.Momenta,
		Assignments:       l.cfg.Assignments,
		Caps:              l.cfg.Caps,
		RuntimeConfig:     l.cfg.RuntimeConfig,
	})
	if err != nil {
		return err
	}
	boundary := &commitBoundary{follower: follower}
	driver, err := batch.New(batch.Config{
		DomainID:      l.cfg.DomainID,
		ExecutorID:    l.executor,
		Domain:        l.dom,
		Store:         rdy.Store,
		Inputs:        boundary,
		Bundles:       l.bundles,
		Receipts:      l.receipts,
		FirstBatchID:  rdy.Position.NextBatchID,
		RuntimeConfig: l.cfg.RuntimeConfig,
	})
	if err != nil {
		return err
	}
	l.store, l.follower, l.driver, l.boundary = rdy.Store, follower, driver, boundary
	l.pos, l.fresh = rdy.Position, rdy.Fresh
	l.pending = nil
	l.accepted, l.recheck = nil, true
	return nil
}

func (l *loop) run(ctx context.Context, rdy recovery.Ready) error {
	l.anchor, l.haveAnchor, l.verify = rdy.Anchor, rdy.HaveAnchor, rdy.VerifyAnchor
	if err := l.build(rdy); err != nil {
		rdy.Store.Close()
		return halt(err)
	}
	defer func() { l.store.Close() }()

	if err := l.reportRecovered(); err != nil {
		return err
	}

	policy := l.cfg.Retry.WithDefaults()
	sourceFailures := 0
	for {
		if ctx.Err() != nil {
			return nil
		}

		if l.above() >= l.cfg.MaxPendingBatches {
			if len(l.pending) > 0 {
				l.boundary.stop = true
			} else {
				n, err := l.cfg.Cursor.NextBatchID(l.cfg.DomainID)
				if errors.Is(err, recovery.ErrHalted) {
					return err
				}
				if err != nil {
					sourceFailures++
					if sourceFailures >= policy.SourceAttempts {
						return fmt.Errorf("%w: cursor source failed %d times in a row: %w", recovery.ErrSourceUnavailable, sourceFailures, err)
					}
					if !sleep(ctx, policy.SourceInterval) {
						return nil
					}
					continue
				}
				sourceFailures = 0
				l.chainNext = n
				if l.above() >= l.cfg.MaxPendingBatches {
					if !sleep(ctx, pollInterval) {
						return nil
					}
					continue
				}
				l.boundary.stop = false
			}
		}

		id := l.pos.NextBatchID + uint64(len(l.pending))
		e, err := l.acceptedFor(id)
		if errors.Is(err, recovery.ErrHalted) {
			return err
		}
		if err != nil {
			sourceFailures++
			if sourceFailures >= policy.SourceAttempts {
				return fmt.Errorf("%w: accepted-entry source failed %d times in a row: %w", recovery.ErrSourceUnavailable, sourceFailures, err)
			}
			if !sleep(ctx, policy.SourceInterval) {
				return nil
			}
			continue
		}
		l.boundary.align = e != nil

		var (
			b  batch.Batch
			ok bool
		)
		if e != nil {
			l.follower.LimitReadAhead(e.LastInputSeq, true)
			b, ok, err = l.driver.NextBatchTo(e.LastInputSeq)
		} else {
			l.follower.LimitReadAhead(0, false)
			b, ok, err = l.driver.NextBatch()
		}
		var reorg *ledger.ReorgError
		switch {
		case errors.As(err, &reorg):
			if err := l.reorg(); err != nil {
				return err
			}
			sourceFailures = 0
			continue
		// An assignment halt also matches ledger.ErrSourceRead, so this case precedes that one.
		case errors.Is(err, recovery.ErrHalted):
			return err
		// The driver may have applied inputs it now discards, so a cap outage is never retried
		// here: the run ends and a restart re-derives from the last commit.
		case errors.Is(err, ledger.ErrCapRead):
			return fmt.Errorf("%w: %w", recovery.ErrSourceUnavailable, err)
		case errors.Is(err, ledger.ErrSourceRead):
			sourceFailures++
			if sourceFailures >= policy.SourceAttempts {
				return fmt.Errorf("%w: momentum source failed %d times in a row: %w", recovery.ErrSourceUnavailable, sourceFailures, err)
			}
			if !sleep(ctx, policy.SourceInterval) {
				return nil
			}
			continue
		case errors.Is(err, batch.ErrMisaligned):
			return l.misaligned(id, err)
		case err != nil:
			return halt(err)
		}
		sourceFailures = 0

		if ok {
			if e != nil {
				if err := settlement.EntryMatches(e, b.Commitment); err != nil {
					return l.misaligned(id, err)
				}
				l.accepted = l.accepted[1:]
				l.recheck = true
			}
			if l.verify {
				if err := l.checkAnchor(b); err != nil {
					return err
				}
			}
			l.pending = append(l.pending, b.Commitment)
		}

		if err := l.commitStep(); err != nil {
			return err
		}

		if !ok && !sleep(ctx, pollInterval) {
			return nil
		}
	}
}

// acceptedFor returns Settlement's accepted entry for batch id, or nil when id is not below
// Settlement's nextBatchId. It fetches a window of entries only when it holds none for id and
// either id is below the highest nextBatchId read or recheck is set, which happens at each
// (re)start and after an aligned batch is consumed.
func (l *loop) acceptedFor(id uint64) (*definition.BatchEntry, error) {
	if len(l.accepted) > 0 {
		return l.accepted[0], nil
	}
	if id >= l.chainNext && !l.recheck {
		return nil, nil
	}
	next, entries, err := l.cfg.Cursor.AcceptedEntries(l.cfg.DomainID, id)
	if err != nil {
		return nil, err
	}
	l.chainNext = next
	l.accepted = entries
	l.recheck = false
	if len(entries) > 0 {
		return entries[0], nil
	}
	if id < next {
		return nil, fmt.Errorf("runtime: no accepted entry returned for batch %d below nextBatchId %d", id, next)
	}
	return nil, nil
}

// withdrawals rebuilds c's L1 withdrawals from c's stored bundle. Every
// failure halts: the bundle is this worker's own, boot checked it is
// present, and Get checks it hashes to c.DAHash.
func (l *loop) withdrawals(c codec.BatchCommitment) ([]batch.Withdrawal, error) {
	bundle, err := l.bundles.Get(c.DAHash)
	if err == nil {
		var ws []batch.Withdrawal
		if ws, err = batch.Withdrawals(bundle, c.OutboxRoot, l.cfg.RuntimeConfig); err == nil {
			return ws, nil
		}
	}
	return nil, halt(fmt.Errorf("batch %d withdrawals: %w: stop the executor, remove %s and re-sync", c.BatchID, err, l.rcfg.Layout.Root))
}

// misaligned halts the domain: the rebuilt batch id does not reproduce Settlement's accepted
// entry, or the input stream cannot end a batch where the entry does.
func (l *loop) misaligned(id uint64, cause error) error {
	return halt(fmt.Errorf("batch %d does not reproduce Settlement's accepted entry: %w: stop the executor, remove %s and re-sync; a re-sync that halts here again means this build does not reproduce the accepted batches", id, cause, l.rcfg.Layout.Root))
}

// above is how many batches, committed or pending, sit above the highest nextBatchId read.
func (l *loop) above() uint64 {
	total := l.pos.NextBatchID + uint64(len(l.pending))
	if total <= l.chainNext {
		return 0
	}
	return total - l.chainNext
}

// commitStep commits the pending records when the follower is at a safe boundary: it holds no
// input it has read but not returned, and the driver holds no carried record — a carried input
// has already been emitted, so the last emitted index would exceed the last pending record's
// LastInputSeq. Otherwise the records stay pending and the next boundary commits them; nothing
// is lost, since an uncommitted batch's inputs are re-derived after a crash.
func (l *loop) commitStep() error {
	if len(l.pending) == 0 {
		return nil
	}
	last := l.pending[len(l.pending)-1]
	cp, ok := l.follower.Checkpoint()
	if !ok {
		return nil
	}
	if emitted, have := l.follower.LastEmittedIndex(); !have || emitted != last.LastInputSeq {
		return nil
	}

	pos := recovery.Position{
		LastInputSeq:   last.LastInputSeq,
		PostStateRoot:  last.PostStateRoot,
		MomentumHeight: cp.Height,
		MomentumHash:   cp.Hash,
		NextOrdinal:    cp.NextOrdinal,
		NextBatchID:    last.BatchID + 1,
	}
	recent := l.follower.RecentMomenta()
	window := make([]recovery.MomentumRef, len(recent))
	for i, m := range recent {
		window[i] = recovery.MomentumRef{Height: m.Height, Hash: m.Hash}
	}
	records := make([]recovery.BatchRecord, len(l.pending))
	for i, c := range l.pending {
		enc, err := c.Encode()
		if err != nil {
			return halt(fmt.Errorf("encode commitment of batch %d: %w", c.BatchID, err))
		}
		records[i] = recovery.BatchRecord{
			BatchID:       c.BatchID,
			Status:        recovery.StatusBuilt,
			FirstInputSeq: c.FirstInputSeq,
			LastInputSeq:  c.LastInputSeq,
			PreStateRoot:  c.PreStateRoot,
			PostStateRoot: c.PostStateRoot,
			DAHash:        c.DAHash,
			Commitment:    enc,
		}
	}
	// Every recovery.Commit failure is transient. That covers its write failures and its
	// pre-write checks (config, malformed position, window contiguity, window end against the
	// position, store.go:485-497). It returns unhalted, and a restart re-derives from the last
	// durable position. A check that fails the same way on every attempt ends in the
	// supervisor's crash-loop halt.
	if err := recovery.Commit(l.rcfg, l.store, pos, records, window); err != nil {
		return err
	}
	committed := l.pending
	l.pos, l.fresh, l.pending = pos, false, nil
	if l.cfg.OnCommit != nil {
		if err := l.cfg.OnCommit(committed, l.withdrawals); err != nil {
			return fmt.Errorf("runtime: report committed batches: %w", err)
		}
	}
	return l.prune()
}

// prune hands a domain.Pruner the highest input index this process
// never applies again: the lower of the finalized anchor's LastInputSeq
// and OldestSnapshotSeq. Rollback restores only a retained snapshot or
// genesis, and a replay from genesis rewrites what the domain pruned,
// so the snapshot bound alone keeps every replayed input readable; the
// anchor bound defers deletion until the batch is finalized. The anchor
// is read fresh and never stored in l.anchor, which boot verification
// owns.
func (l *loop) prune() error {
	pr, ok := l.dom.(domain.Pruner)
	if !ok {
		return nil
	}
	anchor, have, err := l.cfg.Anchors.FinalizedAnchor(l.cfg.DomainID)
	if err != nil {
		log.Printf("runtime: prune skipped: read finalized anchor: %v", err)
		return nil
	}
	if !have {
		return nil
	}
	oldest, ok, err := recovery.OldestSnapshotSeq(l.rcfg.Layout)
	if err != nil {
		return fmt.Errorf("runtime: prune domain store: %w", err)
	}
	if !ok {
		return nil
	}
	if err := pr.Prune(min(anchor.LastInputSeq, oldest)); err != nil {
		return fmt.Errorf("runtime: prune domain store: %w", err)
	}
	return nil
}

// checkAnchor compares the finalized anchor's root against the root this run derived at the
// anchor's input index, once the batch containing that index is built. The bundle carries a
// PostStateRoot per input, so the comparison works at any index inside a batch and needs no
// forced batch boundary at the anchor.
func (l *loop) checkAnchor(b batch.Batch) error {
	seq := l.anchor.LastInputSeq
	switch {
	case seq > b.Commitment.LastInputSeq:
		return nil
	case seq < b.Commitment.FirstInputSeq:
		// The anchor's index is below this batch and was never one of this domain's inputs in
		// the derived stream, so the finalized batch and this derivation disagree about the
		// canonical stream itself.
		return halt(fmt.Errorf("finalized anchor's input %d is not in the derived stream (next batch starts at %d)", seq, b.Commitment.FirstInputSeq))
	}
	inputs, err := codec.DecodeBundle(b.Bundle, l.cfg.RuntimeConfig)
	if err != nil {
		return halt(fmt.Errorf("decode bundle of batch %d: %w", b.Commitment.BatchID, err))
	}
	for _, in := range inputs {
		if in.GlobalInputIndex != seq {
			continue
		}
		result, err := codec.DecodeExecutionResult(in.ExecutionResult, l.cfg.RuntimeConfig)
		if err != nil {
			return halt(fmt.Errorf("decode execution result at input %d: %w", seq, err))
		}
		if result.PostStateRoot != l.anchor.PostStateRoot {
			return halt(fmt.Errorf("derived root %s at input %d differs from the finalized root %s", result.PostStateRoot, seq, l.anchor.PostStateRoot))
		}
		l.verify = false
		return nil
	}
	return halt(fmt.Errorf("batch %d has no record at the finalized anchor's input %d", b.Commitment.BatchID, seq))
}

// reorg handles a *ledger.ReorgError: it drops the uncommitted records, the driver and the
// store, rolls back to the fork parent of the committed position — or to genesis when nothing
// has been committed — re-runs Reconcile against the rolled-back position, and rebuilds.
//
// The ForkParent search usually returns the committed position's own height, because the
// follower's own last consumed height is above the last commit whenever any momentum has been
// consumed since. The rollback there retracts nothing: it reloads the store this method just
// discarded, from the cursor's own snapshot, and leaves the recorded window as it stands.
//
// The follower built afterwards starts at the rolled-back Position, so its next expected
// ordinal rolls back with the cursor.
func (l *loop) reorg() error {
	log.Printf("runtime: reorg detected at committed momentum height %d, rolling back", l.pos.MomentumHeight)
	l.pending = nil
	l.store.Close()

	var (
		rdy recovery.Ready
		err error
	)
	if l.fresh {
		rdy, err = recovery.Rollback(l.rcfg, 0)
	} else {
		height, ok, ferr := recovery.ForkParent(l.rcfg, l.pos)
		if ferr != nil {
			if errors.Is(ferr, recovery.ErrSourceUnavailable) {
				return ferr
			}
			return halt(ferr)
		}
		if !ok {
			return halt(fmt.Errorf("reorg below every momentum height this executor has a record of (committed height %d)", l.pos.MomentumHeight))
		}
		rdy, err = recovery.Rollback(l.rcfg, height)
	}
	if err != nil {
		return halt(err)
	}

	verify, err := recovery.Reconcile(l.rcfg, l.anchor, l.haveAnchor, rdy.Position, rdy.Fresh)
	if err != nil {
		rdy.Store.Close()
		return halt(err)
	}
	l.verify = verify
	if err := l.build(rdy); err != nil {
		rdy.Store.Close()
		return halt(err)
	}
	return l.reportRecovered()
}

// reportRecovered hands OnRecover the commitments of every batch the run holds above the
// finalized anchor, at the position the loop has just reached.
func (l *loop) reportRecovered() error {
	if l.cfg.OnRecover == nil {
		return nil
	}
	cs, err := recovery.Unfinalized(l.rcfg.Layout, l.anchor, l.haveAnchor)
	if err != nil {
		return halt(err)
	}
	if err := l.cfg.OnRecover(l.pos.NextBatchID, cs, l.withdrawals); err != nil {
		return fmt.Errorf("runtime: report recovered batches: %w", err)
	}
	return nil
}
