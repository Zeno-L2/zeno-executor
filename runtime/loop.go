package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math/big"
	"slices"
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
// once the cursor, or a re-cut into fewer batches, shows room.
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

// built is a batch the loop built: its commitment and the fee of each
// of its inputs whose fee is not zero, by input index.
type built struct {
	c    codec.BatchCommitment
	fees map[uint64]codec.U256
}

// errFollowSource marks an error from reading Settlement's accepted
// entries or nextBatchId in follow or recut that is not a halt: the run
// retries it as a source outage.
var errFollowSource = errors.New("runtime: accepted-entry read")

// loop is the execution loop's state. pos mirrors the last durable
// position: it comes from Ready at boot and from every successful
// Commit. After a re-cut that replaced committed batches, its
// NextBatchID is the first pending id, below the durable cursor's,
// until the next commit.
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

	pos recovery.Position
	// pending holds the batches built since the last commit.
	pending []built

	// checked is the lowest id among this executor's own batches that
	// the run has not matched against Settlement's accepted entry. first
	// is the lowest id there is a record of, where that began.
	checked, first uint64
	// unfit is set when the run halts because an accepted batch does not
	// fit this executor's, or a record it needs to follow one is missing or
	// damaged.
	unfit bool
	// heightRead is the consumed momentum height at which follow last
	// read nextBatchId. idle is set when the last pass built no batch.
	heightRead uint64
	idle       bool
	// retract is set while a re-cut has replaced committed batches and
	// the commit that writes the replacement is not yet reported.
	// retractFrom is the lowest batch id it replaced.
	retract     bool
	retractFrom uint64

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
	startHeight, startOrdinal := uint64(1), uint64(0)
	var trail ledger.InputTrail
	var startHash types.Hash
	if !rdy.Fresh {
		startHeight, startOrdinal = rdy.Position.MomentumHeight+1, rdy.Position.NextOrdinal
		trail = rdy.Position.Trail
		startHash = rdy.Position.MomentumHash
	}
	follower, err := ledger.New(ledger.Config{
		DomainID:          l.cfg.DomainID,
		ConfirmationDepth: l.cfg.ConfirmationDepth,
		StartHeight:       startHeight,
		StartOrdinal:      startOrdinal,
		StartTrail:        trail,
		StartHash:         startHash,
		MaxBufferedInputs: commitInputInterval,
		Source:            l.cfg.Momenta,
		Assignments:       l.cfg.Assignments,
		Caps:              l.cfg.Caps,
		Configs:           l.cfg.Configs,
	})
	if err != nil {
		return err
	}
	boundary := &commitBoundary{follower: follower}
	driver, err := batch.New(batch.Config{
		DomainID:     l.cfg.DomainID,
		ExecutorID:   l.executor,
		Domain:       l.dom,
		Store:        rdy.Store,
		Inputs:       boundary,
		Bundles:      l.bundles,
		Receipts:     l.receipts,
		FirstBatchID: rdy.Position.NextBatchID,
		OnApplied:    l.cfg.OnProgress,
	})
	if err != nil {
		return err
	}
	l.store, l.follower, l.driver, l.boundary = rdy.Store, follower, driver, boundary
	l.pos = rdy.Position
	l.pending = nil
	l.accepted, l.recheck = nil, true
	return nil
}

func (l *loop) run(ctx context.Context, rdy recovery.Ready) (err error) {
	defer func() { err = l.unlessReplaced(ctx, err) }()
	l.anchor, l.haveAnchor, l.verify = rdy.Anchor, rdy.HaveAnchor, rdy.VerifyAnchor
	if err := l.build(rdy); err != nil {
		rdy.Store.Close()
		return halt(err)
	}
	defer func() { l.store.Close() }()

	l.first = l.pos.NextBatchID
	if rdy.HaveRecords {
		l.first = rdy.FirstRecord
	}
	l.checked = l.first

	if err := l.reportRecovered(rdy); err != nil {
		return err
	}

	policy := l.cfg.Retry.WithDefaults()
	sourceFailures := 0
	for {
		if ctx.Err() != nil {
			return nil
		}

		if l.above() < l.cfg.MaxPendingBatches {
			l.boundary.stop = false
		} else {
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
				l.chainNext = n
				if l.above() >= l.cfg.MaxPendingBatches {
					followed, err := l.followWithoutRoom()
					if errors.Is(err, errFollowSource) {
						sourceFailures++
						if sourceFailures >= policy.SourceAttempts {
							return fmt.Errorf("%w: accepted-entry source failed %d times in a row: %w", recovery.ErrSourceUnavailable, sourceFailures, err)
						}
						if !sleep(ctx, policy.SourceInterval) {
							return nil
						}
						continue
					}
					if err != nil {
						return err
					}
					sourceFailures = 0
					if !followed && !sleep(ctx, pollInterval) {
						return nil
					}
					continue
				}
				sourceFailures = 0
				l.boundary.stop = false
			}
		}

		if err := l.follow(); err != nil {
			if !errors.Is(err, errFollowSource) {
				return err
			}
			sourceFailures++
			if sourceFailures >= policy.SourceAttempts {
				return fmt.Errorf("%w: accepted-entry source failed %d times in a row: %w", recovery.ErrSourceUnavailable, sourceFailures, err)
			}
			if !sleep(ctx, policy.SourceInterval) {
				return nil
			}
			continue
		}

		if _, emitted := l.follower.LastEmittedIndex(); !emitted && len(l.pending) > 0 {
			// A re-cut right after the start. Once it is committed, there
			// may be no room left for a further batch.
			if err := l.commitStep(); err != nil {
				return err
			}
			if len(l.pending) == 0 {
				continue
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
		if e != nil && l.checked < id {
			// Settlement accepted more batches after follow looked, and
			// some of them stand where this executor still has unmatched
			// batches of its own. Those come first: batch id starts where
			// the accepted ones before it end.
			l.accepted, l.recheck = nil, true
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
			return halt(fmt.Errorf("reorg deeper than confirmationDepth %d: domain %d: %w; %s: restart the executor: it resumes from the committed cursor, and its boot halts naming the -rollback-reorg entry to use if the reorg also replaced the cursor's momentum", l.cfg.ConfirmationDepth, l.cfg.DomainID, reorg, l.cursorText()))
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
		// A bundle or receipt store failure is transient, as a
		// recovery.Commit failure is: the driver applied inputs it now
		// discards, so the run ends unhalted and a restart re-derives
		// them from the last commit. One that recurs ends in the
		// supervisor's crash-loop halt.
		case errors.Is(err, batch.ErrStore):
			return err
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
				l.checked = id + 1
			}
			if l.verify {
				if err := l.checkAnchor(b); err != nil {
					return err
				}
			}
			l.pending = append(l.pending, built{c: b.Commitment, fees: b.Fees})
		}

		if err := l.commitStep(); err != nil {
			return err
		}

		l.idle = !ok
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

// withdrawals rebuilds c's L1 withdrawals and burns from c's stored
// bundle. A bundle the file system fails to read is transient: the
// error wraps recovery.ErrBundleRead, unhalted, and a restart reads it
// again. Every other failure halts: boot checked the bundle is
// present, and Get checks it hashes to c.DAHash.
func (l *loop) withdrawals(c codec.BatchCommitment) ([]batch.Withdrawal, error) {
	bundle, err := l.bundles.Get(c.DAHash)
	if errors.Is(err, recovery.ErrBundleRead) {
		return nil, fmt.Errorf("batch %d withdrawals: %w", c.BatchID, err)
	}
	if err == nil {
		var ws []batch.Withdrawal
		if ws, err = batch.Withdrawals(bundle, c.OutboxRoot); err == nil {
			return ws, nil
		}
	}
	return nil, halt(fmt.Errorf("batch %d withdrawals: %w: stop the executor, remove %s and re-sync", c.BatchID, err, l.rcfg.Layout.Root))
}

// misaligned halts the domain: the rebuilt batch id does not reproduce Settlement's accepted
// entry, or the input stream cannot end a batch where the entry does.
func (l *loop) misaligned(id uint64, cause error) error {
	l.unfit = true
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

// followWithoutRoom follows accepted batches while there is no room for
// a further one, and commits a re-cut that follows from it. It builds
// nothing. When another member's batches stand in the place of this
// executor's, none that it holds can be sent before the re-cut, so
// waiting for room would wait for somebody else. It reports whether it
// got any further.
func (l *loop) followWithoutRoom() (bool, error) {
	checked, next := l.checked, l.pos.NextBatchID
	if checked >= min(l.chainNext, next) {
		return false, nil
	}
	if err := l.follow(); err != nil {
		return false, err
	}
	moved := l.checked != checked || l.pos.NextBatchID != next
	return moved, l.commitStep()
}

// commitStep commits the pending records when the follower is at a safe boundary: it holds no
// input it has read but not returned, and the driver holds no carried record — a carried input
// has already been emitted, so the last emitted index would exceed the last pending record's
// LastInputSeq. Otherwise the records stay pending and the next boundary commits them; nothing
// is lost, since an uncommitted batch's inputs are re-derived after a crash.
//
// Until the follower has emitted an input, what is pending is a re-cut of committed batches. It
// commits when it holds every committed input, at the committed position when the follower has no
// checkpoint of its own yet.
func (l *loop) commitStep() error {
	if len(l.pending) == 0 {
		return nil
	}
	last := l.pending[len(l.pending)-1].c
	cp, ok := l.follower.Checkpoint()
	recent := l.follower.RecentMomenta()
	emitted, have := l.follower.LastEmittedIndex()
	if !have {
		emitted = l.pos.LastInputSeq
		if !ok {
			cp = ledger.Checkpoint{Height: l.pos.MomentumHeight, Hash: l.pos.MomentumHash, NextOrdinal: l.pos.NextOrdinal, Trail: l.pos.Trail}
			recent, ok = nil, true
		}
	}
	if !ok || emitted != last.LastInputSeq {
		return nil
	}

	pos := recovery.Position{
		LastInputSeq:   last.LastInputSeq,
		PostStateRoot:  last.PostStateRoot,
		MomentumHeight: cp.Height,
		MomentumHash:   cp.Hash,
		NextOrdinal:    cp.NextOrdinal,
		Trail:          cp.Trail,
		NextBatchID:    last.BatchID + 1,
	}
	window := make([]recovery.MomentumRef, len(recent))
	for i, m := range recent {
		window[i] = recovery.MomentumRef{Height: m.Height, Hash: m.Hash}
	}
	records := make([]recovery.BatchRecord, len(l.pending))
	committed := make([]codec.BatchCommitment, len(l.pending))
	for i, b := range l.pending {
		rec, err := batchRecord(b)
		if err != nil {
			return halt(fmt.Errorf("encode commitment of batch %d: %w", b.c.BatchID, err))
		}
		records[i] = rec
		committed[i] = b.c
	}
	// Every recovery.Commit failure is transient. That covers its write failures and its
	// pre-write checks (config, malformed position, window contiguity, window end against the
	// position, store.go:485-497). It returns unhalted, and a restart re-derives from the last
	// durable position. A check that fails the same way on every attempt ends in the
	// supervisor's crash-loop halt.
	if err := recovery.Commit(l.rcfg, l.store, pos, records, window); err != nil {
		return err
	}
	l.pos, l.pending = pos, nil
	if l.retract && l.cfg.OnRecover != nil {
		if err := l.cfg.OnRecover(l.retractFrom, nil, l.withdrawals); err != nil {
			return fmt.Errorf("runtime: report replaced batches: %w", err)
		}
	}
	if l.cfg.OnCommit != nil {
		if err := l.cfg.OnCommit(committed, l.withdrawals); err != nil {
			return fmt.Errorf("runtime: report committed batches: %w", err)
		}
	}
	if l.retract {
		if err := recovery.ClearRecut(l.rcfg.Layout); err != nil {
			return fmt.Errorf("runtime: %w", err)
		}
		l.retract = false
	}
	return nil
}

// batchRecord is the stored record of b: its commitment's fields and
// the fee of each input whose fee is not zero, ascending by input
// index.
func batchRecord(b built) (recovery.BatchRecord, error) {
	c := b.c
	enc, err := c.Encode()
	if err != nil {
		return recovery.BatchRecord{}, err
	}
	rec := recovery.BatchRecord{
		BatchID:       c.BatchID,
		Status:        recovery.StatusBuilt,
		FirstInputSeq: c.FirstInputSeq,
		LastInputSeq:  c.LastInputSeq,
		PreStateRoot:  c.PreStateRoot,
		PostStateRoot: c.PostStateRoot,
		DAHash:        c.DAHash,
		Commitment:    enc,
	}
	for _, index := range slices.Sorted(maps.Keys(b.fees)) {
		f := b.fees[index]
		rec.InputFees = append(rec.InputFees, recovery.InputFee{InputSeq: index, Fee: new(big.Int).SetBytes(f[:])})
	}
	return rec, nil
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
	cfg := codec.WidestRuntimeConfig()
	inputs, err := codec.DecodeBundle(b.Bundle, cfg)
	if err != nil {
		return halt(fmt.Errorf("decode bundle of batch %d: %w", b.Commitment.BatchID, err))
	}
	for _, in := range inputs {
		if in.GlobalInputIndex != seq {
			continue
		}
		result, err := codec.DecodeExecutionResult(in.ExecutionResult, cfg)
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

// unlessReplaced is the last look before the domain halts because an accepted batch does not fit
// this executor's. The run compares each batch with Settlement's entry once. A reorg above the
// height the follower has consumed can replace an entry after that, and the follower sees nothing
// of it. The next start compares from the first record on and follows what is there now, so the
// error does not halt then. It leaves the remedy of err out, which is to remove the directory.
//
// A read of Settlement gets the source policy's attempts. When they run out, or the file system
// fails to read a record, it is open whether to halt: the run ends, and the next one finds out.
func (l *loop) unlessReplaced(ctx context.Context, err error) error {
	if !l.unfit || !errors.Is(err, recovery.ErrHalted) {
		return err
	}
	policy := l.cfg.Retry.WithDefaults()
	read := func(id uint64) ([]*definition.BatchEntry, error) {
		for attempt := 1; ; attempt++ {
			_, entries, err := l.cfg.Cursor.AcceptedEntries(l.cfg.DomainID, id)
			if err == nil {
				return entries, nil
			}
			if errors.Is(err, recovery.ErrHalted) || attempt >= policy.SourceAttempts || !sleep(ctx, policy.SourceInterval) {
				return nil, sourceErr(err)
			}
		}
	}
	same, rerr := l.stillAccepted(l.first, l.checked, read)
	if next := l.pos.NextBatchID + uint64(len(l.pending)); rerr == nil && same && len(l.accepted) > 0 {
		// The entry for the batch the run was to build next.
		was, now := l.accepted[0], []*definition.BatchEntry(nil)
		now, rerr = read(next)
		same = len(now) > 0 && now[0].FirstInputSeq == was.FirstInputSeq && now[0].LastInputSeq == was.LastInputSeq &&
			now[0].DaHash == was.DaHash && now[0].PostStateRoot == was.PostStateRoot
	}
	switch {
	case errors.Is(rerr, recovery.ErrHalted):
		return err
	case errors.Is(rerr, errFollowSource):
		return fmt.Errorf("%w: an accepted batch does not fit this executor's, and those before it could not be read again: %w", recovery.ErrSourceUnavailable, rerr)
	case rerr != nil:
		return fmt.Errorf("an accepted batch does not fit this executor's, and those before it could not be compared again: %w", rerr)
	case same:
		return err
	}
	return errReplaced
}

// errReplaced ends a run whose batches Settlement no longer holds. It does not halt.
var errReplaced = errors.New("runtime: a reorg replaced accepted batches this run had read; the next start follows the ones there are now")

// stillAccepted reports whether this executor's batches from up to, but not including, end are the
// ones Settlement holds. read returns the entries from a batch id on.
func (l *loop) stillAccepted(from, end uint64, read func(id uint64) ([]*definition.BatchEntry, error)) (bool, error) {
	for id := from; id < end; {
		entries, err := read(id)
		if err != nil {
			return false, err
		}
		if len(entries) == 0 {
			return false, nil
		}
		for _, e := range entries[:min(uint64(len(entries)), end-id)] {
			b, err := l.ownBatch(id)
			if err != nil {
				return false, err
			}
			if settlement.EntryMatches(e, b.c) != nil {
				return false, nil
			}
			id++
		}
	}
	return true, nil
}

// cursorText names the committed cursor for a halt message.
func (l *loop) cursorText() string {
	if l.pos.MomentumHeight == 0 {
		return "no committed cursor yet"
	}
	return fmt.Sprintf("the committed cursor is momentum %d %s", l.pos.MomentumHeight, l.pos.MomentumHash)
}

// reportRecovered reports what boot read to the supervisor. from is the
// position's NextBatchID, lowered to the lowest id of a replacing
// commit boot finished when that is lower. The commitments of
// rdy.Unfinalized below from go to OnRecover, and those at or above it
// go to OnCommit when there are any. When boot found recut.json, it is
// removed once both calls returned.
func (l *loop) reportRecovered(rdy recovery.Ready) error {
	from := l.pos.NextBatchID
	if rdy.Recut && rdy.RecutFrom < from {
		from = rdy.RecutFrom
	}
	if l.cfg.OnRecover != nil || (rdy.Recut && l.cfg.OnCommit != nil) {
		cs, err := recovery.Unfinalized(l.rcfg.Layout, rdy.Unfinalized)
		if err != nil {
			return halt(err)
		}
		var below, above []codec.BatchCommitment
		for _, c := range cs {
			if c.BatchID < from {
				below = append(below, c)
			} else {
				above = append(above, c)
			}
		}
		if l.cfg.OnRecover != nil {
			if err := l.cfg.OnRecover(from, below, l.withdrawals); err != nil {
				return fmt.Errorf("runtime: report recovered batches: %w", err)
			}
		}
		if len(above) > 0 && l.cfg.OnCommit != nil {
			if err := l.cfg.OnCommit(above, l.withdrawals); err != nil {
				return fmt.Errorf("runtime: report committed batches: %w", err)
			}
		}
	}
	if rdy.Recut {
		if err := recovery.ClearRecut(l.rcfg.Layout); err != nil {
			return fmt.Errorf("runtime: %w", err)
		}
	}
	return nil
}

// sourceErr marks err, a failed read of Settlement's accepted entries
// or nextBatchId, as a source outage the run retries. An error wrapping
// recovery.ErrHalted is returned as it is.
func sourceErr(err error) error {
	if errors.Is(err, recovery.ErrHalted) {
		return err
	}
	return fmt.Errorf("%w: %w", errFollowSource, err)
}

// follow compares this executor's own batches, from checked up, with
// Settlement's accepted entries. A batch that matches advances checked.
// The first difference halts the domain when the entry names this
// executor's pillar, and otherwise re-cuts the own batches from it.
//
// It reads nextBatchId once per consumed momentum height while own
// batches stay unchecked and the previous pass built nothing:
// Settlement's nextBatchId at the confirmed height changes only when
// that height moves. It leaves recheck and accepted to acceptedFor.
func (l *loop) follow() error {
	own := l.pos.NextBatchID + uint64(len(l.pending))
	if l.checked >= own {
		return nil
	}
	if l.checked >= l.chainNext && !l.recheck {
		recent := l.follower.RecentMomenta()
		if !l.idle || len(recent) == 0 || recent[len(recent)-1].Height == l.heightRead {
			return nil
		}
		n, err := l.cfg.Cursor.NextBatchID(l.cfg.DomainID)
		if err != nil {
			return sourceErr(err)
		}
		l.heightRead, l.chainNext = recent[len(recent)-1].Height, n
		if l.checked >= l.chainNext {
			return nil
		}
	}

	for first := true; first || (l.checked < own && l.checked < l.chainNext); first = false {
		next, entries, err := l.cfg.Cursor.AcceptedEntries(l.cfg.DomainID, l.checked)
		if err != nil {
			return sourceErr(err)
		}
		l.chainNext = next
		if len(entries) == 0 {
			return nil
		}
		for i, e := range entries {
			if l.checked >= own {
				break
			}
			b, err := l.ownBatch(l.checked)
			if err != nil {
				return err
			}
			err = settlement.EntryMatches(e, b.c)
			if err == nil {
				l.checked++
				continue
			}
			if e.ExecutorPillar == l.cfg.PillarName {
				return l.misaligned(l.checked, err)
			}
			return l.recut(l.checked, entries[i:])
		}
	}
	return nil
}

// resync halts the domain with the re-sync remedy: the records a re-cut
// needs are not on disk as it needs them.
func (l *loop) resync(format string, args ...any) error {
	l.unfit = true
	return halt(fmt.Errorf("%s: stop the executor, remove %s and re-sync", fmt.Sprintf(format, args...), l.rcfg.Layout.Root))
}

// ownBatch returns this executor's batch id: from pending when id is at
// or above the durable NextBatchID, else from its stored record, with
// the fee of each input from the record's input fees. A record the file
// system fails to read is returned unhalted, and a missing record or a
// fee that does not fit halts with the re-sync remedy.
func (l *loop) ownBatch(id uint64) (built, error) {
	if id >= l.pos.NextBatchID {
		i := id - l.pos.NextBatchID
		if i >= uint64(len(l.pending)) {
			return built{}, l.resync("batch %d is not one of this executor's batches", id)
		}
		return l.pending[i], nil
	}
	rec, ok, err := recovery.ReadBatchRecord(l.rcfg.Layout, id)
	if err != nil {
		return built{}, fmt.Errorf("runtime: %w", err)
	}
	if !ok {
		return built{}, l.resync("the record of batch %d is missing", id)
	}
	cs, err := recovery.Unfinalized(l.rcfg.Layout, []recovery.BatchRecord{rec})
	if err != nil {
		return built{}, err
	}
	b := built{c: cs[0]}
	for _, f := range rec.InputFees {
		fee, err := codec.U256FromBig(f.Fee)
		if err != nil {
			return built{}, l.resync("batch %d: the fee of input %d: %v", id, f.InputSeq, err)
		}
		if b.fees == nil {
			b.fees = map[uint64]codec.U256{}
		}
		b.fees[f.InputSeq] = fee
	}
	return b, nil
}

// ownRecords hands out the records of own batches from next up to end,
// in input order, loading one stored batch at a time.
type ownRecords struct {
	l         *loop
	next, end uint64
	cur       []batch.Record
}

// load reads own batch next into cur. A bundle or sidecar the file
// system fails to read is returned unhalted, and every other failure
// halts with the re-sync remedy.
func (s *ownRecords) load() error {
	l := s.l
	b, err := l.ownBatch(s.next)
	if err != nil {
		return err
	}
	c := b.c
	bundle, err := l.bundles.Get(c.DAHash)
	if err == nil {
		var sidecar []byte
		if sidecar, err = l.receipts.Get(c.DAHash); err == nil {
			if s.cur, err = batch.Records(c, bundle, sidecar, b.fees); err == nil {
				s.next++
				if l.cfg.OnProgress != nil {
					l.cfg.OnProgress(c.LastInputSeq)
				}
				return nil
			}
		}
	}
	if errors.Is(err, recovery.ErrBundleRead) {
		return fmt.Errorf("batch %d: %w", c.BatchID, err)
	}
	return l.resync("batch %d cannot be rebuilt from its stored files: %v", c.BatchID, err)
}

// take returns the records from input first to input last, across
// loaded batches. The first record must be input first and input last
// must be one of the records, else the batch id Settlement accepted
// does not reproduce.
func (s *ownRecords) take(id, first, last uint64) ([]batch.Record, error) {
	var out []batch.Record
	for {
		if len(s.cur) == 0 {
			if s.next >= s.end {
				return nil, s.l.misaligned(id, fmt.Errorf("this executor's inputs end at %d, before the accepted batch's last input %d", s.lastTaken(out), last))
			}
			if err := s.load(); err != nil {
				return nil, err
			}
		}
		r := s.cur[0]
		if len(out) == 0 && r.Index() != first {
			return nil, s.l.misaligned(id, fmt.Errorf("the accepted batch starts at input %d and this executor's next input is %d", first, r.Index()))
		}
		if r.Index() > last {
			return nil, s.l.misaligned(id, fmt.Errorf("the accepted batch's last input %d is not one of this executor's inputs", last))
		}
		out = append(out, r)
		s.cur = s.cur[1:]
		if r.Index() == last {
			return out, nil
		}
	}
}

// lastTaken is the index of the last record in out, or 0 when it is
// empty.
func (s *ownRecords) lastTaken(out []batch.Record) uint64 {
	if len(out) == 0 {
		return 0
	}
	return out[len(out)-1].Index()
}

// rest returns every record not yet taken, up to the last own batch.
func (s *ownRecords) rest() ([]batch.Record, error) {
	out := s.cur
	s.cur = nil
	for s.next < s.end {
		if err := s.load(); err != nil {
			return nil, err
		}
		out = append(out, s.cur...)
		s.cur = nil
	}
	return out, nil
}

// nextSet returns the untaken rest of the loaded batch when it is not
// empty, else the next own batch whole. It reports false when none is
// left.
func (s *ownRecords) nextSet() ([]batch.Record, bool, error) {
	if len(s.cur) == 0 {
		if s.next >= s.end {
			return nil, false, nil
		}
		if err := s.load(); err != nil {
			return nil, false, err
		}
	}
	out := s.cur
	s.cur = nil
	return out, true, nil
}

// recut rebuilds this executor's own batches from k so that they follow
// Settlement's accepted entries, which entries holds from batch k. It
// rebuilds each accepted batch from the records of inputs the executor
// already executed and checks it against its entry. When an entry ends
// past the last executed input, the records after the last followed
// input become the open batch the aligned build continues from L1
// inputs. When the entries run out first, the rest of the own batch
// that held the last followed input forms one batch and every later own
// batch keeps its inputs whole under the next id. The result replaces
// the pending batches from k at the next commit; nothing is executed
// again.
//
// A re-cut set is a subset of a set the driver admitted, so it stays
// within every per-batch cap. Its refunds pass the per-batch refund
// check because each refund is at most its own input's deposit, which
// the set also holds (see batch.CheckEffects).
func (l *loop) recut(k uint64, entries []*definition.BatchEntry) error {
	own := l.pos.NextBatchID + uint64(len(l.pending))
	last, err := l.ownBatch(own - 1)
	if err != nil {
		return err
	}
	lastBuilt := last.c.LastInputSeq
	src := &ownRecords{l: l, next: k, end: own}

	start, err := l.ownBatch(k)
	if err != nil {
		return err
	}
	if start.c.FirstInputSeq != entries[0].FirstInputSeq {
		return l.resync("batch %d: Settlement's accepted batch starts at input %d and this executor's at input %d, so the records this executor needs to follow it are gone", k, entries[0].FirstInputSeq, start.c.FirstInputSeq)
	}

	var out []built
	var open []batch.Record
	id, win, openSet := k, entries, false
	for {
		if len(win) == 0 && id < l.chainNext {
			next, fetched, err := l.cfg.Cursor.AcceptedEntries(l.cfg.DomainID, id)
			if err != nil {
				return sourceErr(err)
			}
			l.chainNext, win = next, fetched
		}
		if len(win) == 0 {
			break
		}
		e := win[0]
		if e.LastInputSeq > lastBuilt {
			if open, err = src.rest(); err != nil {
				return err
			}
			if len(open) > 0 && open[0].Index() != e.FirstInputSeq {
				return l.misaligned(id, fmt.Errorf("the accepted batch starts at input %d and this executor's next input is %d", e.FirstInputSeq, open[0].Index()))
			}
			openSet = true
			break
		}
		recs, err := src.take(id, e.FirstInputSeq, e.LastInputSeq)
		if err != nil {
			return err
		}
		b, err := l.driver.Assemble(id, recs)
		if err != nil {
			if errors.Is(err, batch.ErrStore) {
				return err
			}
			return halt(err)
		}
		if err := settlement.EntryMatches(e, b.Commitment); err != nil {
			return l.misaligned(id, err)
		}
		out = append(out, built{c: b.Commitment, fees: b.Fees})
		id++
		win = win[1:]
	}
	followed := id

	if !openSet {
		for {
			set, ok, err := src.nextSet()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			b, err := l.driver.Assemble(id, set)
			if err != nil {
				if errors.Is(err, batch.ErrStore) {
					return err
				}
				return halt(err)
			}
			out = append(out, built{c: b.Commitment, fees: b.Fees})
			id++
		}
	}
	if err := l.driver.Resume(id, open); err != nil {
		return halt(err)
	}

	if k < l.pos.NextBatchID {
		if !l.retract || k < l.retractFrom {
			l.retractFrom = k
		}
		l.retract = true
		l.pos.NextBatchID = k
		l.pending = out
	} else {
		l.pending = append(l.pending[:k-l.pos.NextBatchID], out...)
	}
	l.checked, l.accepted = followed, win

	cont := ""
	if openSet {
		cont = fmt.Sprintf(" and continues batch %d from L1 inputs", id)
	}
	log.Printf("runtime: domain %d: Settlement accepted pillar %q's batch %d over inputs %d-%d; this executor re-cut its batches from %d into %d batches%s",
		l.cfg.DomainID, entries[0].ExecutorPillar, entries[0].BatchId, entries[0].FirstInputSeq, entries[0].LastInputSeq, k, len(out), cont)
	return nil
}
