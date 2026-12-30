package supervisor

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"math/big"
	"sort"
	"time"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ipc"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
)

type handOffMode int

const (
	verifyHandOff     handOffMode = iota // verify against ref, store verified
	compareHandOff                       // compare with the stored hand-off
	unverifiedHandOff                    // Settlement unreadable: store unverified
	discardHandOff                       // another member's accepted batch made the batch wrong: its withdrawals are read and dropped
	keepHandOff                          // Settlement unreadable over a verified file of another root: keep the report in memory
)

const (
	// unverifiedRetryInterval is the wait between two retries of a
	// domain's unverified files while Settlement answers.
	unverifiedRetryInterval = time.Second
	// unverifiedRetryMax caps the wait after repeated failures.
	unverifiedRetryMax = 60 * time.Second
	// unverifiedReadTimeout bounds how long one retry's Settlement read
	// may delay a reply to the worker.
	unverifiedReadTimeout = 2 * time.Second
)

// verifyRetry is one domain's retry schedule for unverified files.
// serve reads and writes it under st.mu.
type verifyRetry struct {
	base    time.Duration      // wait after a success; set by New
	max     time.Duration      // cap on the wait after failures; set by New
	timeout time.Duration      // bound on one Settlement read; 0 waits without a bound; set by New
	delay   time.Duration      // current wait; base after a success, doubled after a failure
	after   time.Time          // no retry before this
	failing bool               // the current run of failures is already logged
	pending <-chan entryResult // a timed-out read still running; nil when none
}

// entryResult is one finished AcceptedEntry read.
type entryResult struct {
	e   *definition.BatchEntry
	err error
}

// reference is what a batch's withdrawals are verified against.
type reference struct {
	root    types.Hash
	first   uint64 // lowest inputIndex allowed
	last    uint64 // highest inputIndex allowed
	summary codec.AssetFlowSummary
}

// handOff is one batch's open hand-off, from its Committed or Recovered
// to its WithdrawalsEnd.
type handOff struct {
	c              codec.BatchCommitment
	committed      bool // opened by a Committed; false for a Recovered
	mode           handOffMode
	ref            reference          // verify mode
	stored         []StoredWithdrawal // compare mode
	storedVerified bool               // compare mode: the stored file is verified
	storedRoot     types.Hash         // compare mode: the stored file's OutboxRoot
	src            Sources            // what close reads an accepted entry through
	got            []StoredWithdrawal // received withdrawals, in order
	prevInput      uint64             // the previous withdrawal's inputIndex, valid when got is non-empty
	prevOutbox     uint32             // the previous withdrawal's outboxIndex, valid when got is non-empty
}

// storeError wraps err as a withdrawal store failure.
func storeError(what string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrWithdrawalStore, what, err)
}

// openHandOff checks c, decides how its withdrawals are checked and
// returns the open hand-off. A report that another member's accepted
// batch made wrong, as checkTip finds or as the entry below shows, is
// read and dropped. A batch with an unverified file is compared with it
// whatever the observed nextBatchId. A batch at or above the observed
// nextBatchId is verified against its own commitment. A batch below it
// with a verified file of its own outbox root is compared with the
// file. A batch below it with no such file is verified against
// Settlement's accepted entry, or stored unverified when Settlement
// cannot be read. A file of another outbox root holds another batch's
// withdrawals: the entry decides, a failed read keeps the file, leaves
// the report owed and keeps it with its withdrawals for retryUnverified,
// and the verified report replaces the file.
func openHandOff(c codec.BatchCommitment, committed bool, w WorkerConfig, executor types.Address, src Sources, st *workerState) (*handOff, error) {
	if err := checkCommitment(c, w, executor); err != nil {
		return nil, err
	}
	stale, err := checkTip(c, src, st)
	if err != nil {
		return nil, err
	}
	if stale {
		return &handOff{c: c, committed: committed, mode: discardHandOff}, nil
	}
	h := &handOff{c: c, committed: committed, src: src}

	verified, ok := st.withdrawals.Lookup(c.BatchID)
	if ok && !verified {
		ho, found, err := h.compareWith(st)
		if err == nil && !found {
			err = storeError(fmt.Sprintf("batch %d", c.BatchID), errors.New("file is missing"))
		}
		return ho, err
	}

	st.mu.Lock()
	next := st.chainNext
	if c.BatchID >= next {
		err := checkHold(c, st)
		st.mu.Unlock()
		if err != nil {
			return nil, err
		}
		h.mode = verifyHandOff
		h.ref = reference{root: c.OutboxRoot, first: c.FirstInputSeq, last: c.LastInputSeq, summary: c.AssetFlowSummary}
		return h, nil
	}
	st.mu.Unlock()

	other := false
	if ok {
		ho, found, err := h.compareWith(st)
		if err != nil {
			return nil, err
		}
		if found && ho.storedRoot == c.OutboxRoot {
			return ho, nil
		}
		// The relayer can remove a verified file between the lookup and
		// the load; the batch is then checked against Settlement. A
		// file whose root is not the batch's holds another batch's
		// withdrawals, which the entry decides.
		other = found
		h = &handOff{c: c, committed: committed, src: src}
	}

	e, err := acceptedEntry(c.DomainID, c.BatchID, src, st)
	if err != nil {
		if errors.Is(err, recovery.ErrHalted) {
			return nil, fault(st, fmt.Errorf("%w: domain %d batch %d has no readable accepted entry: %w", ErrInconsistent, c.DomainID, c.BatchID, err))
		}
		if other {
			st.mu.Lock()
			st.owed = &c
			st.mu.Unlock()
			log.Printf("supervisor: domain %d WARN: batch %d: report differs from the stored withdrawals and Settlement cannot be read: %s; the file is kept and the report is compared again", c.DomainID, c.BatchID, redactEndpointErr(st.rawURL, err))
			h.mode = keepHandOff
			return h, nil
		}
		log.Printf("supervisor: domain %d WARN: batch %d withdrawals stored unverified: Settlement read: %s; the supervisor checks them once Settlement answers", c.DomainID, c.BatchID, redactEndpointErr(st.rawURL, err))
		h.mode = unverifiedHandOff
		return h, nil
	}
	if superseded(e, c, st.pillarName) {
		logSuperseded(e, c)
		h.mode = discardHandOff
		return h, nil
	}
	if diff := settlement.EntryMatches(e, c); diff != nil {
		recut, err := foreignBelow(src.Anchors, c.DomainID, c.BatchID, uint64(st.maxHeld), st.pillarName)
		switch {
		case err != nil && errors.Is(err, recovery.ErrHalted):
			return nil, fault(st, fmt.Errorf("%w: domain %d batch %d: Settlement read below it: %w", ErrInconsistent, c.DomainID, c.BatchID, err))
		case err != nil:
			st.mu.Lock()
			st.owed = &c
			st.mu.Unlock()
			h.mode = discardHandOff
			return h, nil
		case recut:
			logRecut(c, diff)
			h.mode = discardHandOff
			return h, nil
		}
	}
	ref, err := referenceOf(e)
	if err != nil {
		return nil, fault(st, fmt.Errorf("%w: domain %d batch %d: Settlement's accepted entry cannot be used: %w", ErrInconsistent, c.DomainID, c.BatchID, err))
	}
	h.mode = verifyHandOff
	h.ref = ref
	return h, nil
}

// compareWith loads the batch's stored file into a compare hand-off.
// found is false, with a nil error, when the store has no file.
func (h *handOff) compareWith(st *workerState) (ho *handOff, found bool, err error) {
	b, ok, err := st.withdrawals.Batch(h.c.BatchID)
	if err != nil {
		return nil, false, storeError(fmt.Sprintf("batch %d", h.c.BatchID), err)
	}
	if !ok {
		return nil, false, nil
	}
	h.mode = compareHandOff
	h.stored = b.Withdrawals
	h.storedVerified = b.Verified
	h.storedRoot = b.OutboxRoot
	return h, true, nil
}

// referenceOf builds the reference from Settlement's accepted entry.
func referenceOf(e *definition.BatchEntry) (reference, error) {
	s, err := codec.DecodeAssetFlowSummary(e.AssetFlowSummary)
	if err != nil {
		return reference{}, err
	}
	return reference{root: e.OutboxRoot, first: e.FirstInputSeq, last: e.LastInputSeq, summary: s}, nil
}

// handOffAmount returns the asset and amount of m, a message a
// hand-off carries: a kind 1 withdrawal or a kind 2 burn. ok is false
// for any other kind.
func handOffAmount(m codec.OutboxMessage) (asset codec.AssetID, amount codec.U256, ok bool) {
	switch t := m.Target.(type) {
	case codec.L1Withdrawal:
		return t.Asset, t.Amount, true
	case codec.L1Burn:
		return t.Asset, t.Amount, true
	}
	return codec.AssetID{}, codec.U256{}, false
}

// add appends one received withdrawal. The frame's placement and the
// hand-off's size are already checked by frameOrder; the content checks
// run in close.
func (h *handOff) add(v ipc.Withdrawal, st *workerState) error {
	m, err := codec.DecodeOutboxMessage(v.Message)
	if err != nil {
		return fmt.Errorf("%w: batch %d withdrawal: %w", ErrMalformed, v.BatchID, err)
	}
	if _, _, ok := handOffAmount(m); !ok {
		return fmt.Errorf("%w: batch %d withdrawal is not a kind 1 or kind 2 outbox message", ErrMalformed, v.BatchID)
	}
	if len(h.got) > 0 && !after(m.InputIndex, m.OutboxIndex, h.prevInput, h.prevOutbox) {
		return fault(st, fmt.Errorf("%w: domain %d batch %d withdrawal (%d, %d) is not after (%d, %d)",
			ErrInconsistent, h.c.DomainID, h.c.BatchID, m.InputIndex, m.OutboxIndex, h.prevInput, h.prevOutbox))
	}
	h.got = append(h.got, StoredWithdrawal{Message: v.Message, Proof: v.Proof})
	h.prevInput, h.prevOutbox = m.InputIndex, m.OutboxIndex
	return nil
}

// close finishes the hand-off: it checks and stores the received
// withdrawals as the mode says and, once they are stored and verified,
// records the batch.
func (h *handOff) close(st *workerState) error {
	c := h.c
	switch h.mode {
	case verifyHandOff:
		if err := verifyBatch(h.ref, h.got); err != nil {
			return fault(st, fmt.Errorf("%w: domain %d batch %d withdrawals fail verification: %w", ErrInconsistent, c.DomainID, c.BatchID, err))
		}
		b := StoredBatch{DomainID: c.DomainID, BatchID: c.BatchID, Verified: true, OutboxRoot: h.ref.root, Withdrawals: h.got}
		if err := st.withdrawals.Put(b); err != nil {
			return storeError(fmt.Sprintf("write batch %d", c.BatchID), err)
		}
	case discardHandOff:
		return nil
	case keepHandOff:
		keepReport(StoredBatch{DomainID: c.DomainID, BatchID: c.BatchID, Withdrawals: h.got}, st)
		return nil
	case compareHandOff:
		var cause error
		if len(h.got) != len(h.stored) {
			cause = fmt.Errorf("%w: domain %d batch %d differs from the stored hand-off: %d withdrawals, stored %d",
				ErrInconsistent, c.DomainID, c.BatchID, len(h.got), len(h.stored))
		}
		for i, g := range h.got {
			if cause != nil {
				break
			}
			s := h.stored[i]
			if !bytes.Equal(g.Message, s.Message) || !bytes.Equal(g.Proof, s.Proof) {
				cause = fmt.Errorf("%w: domain %d batch %d differs from the stored hand-off at withdrawal %d",
					ErrInconsistent, c.DomainID, c.BatchID, i)
			}
		}
		if cause != nil {
			if !h.storedVerified {
				return h.unverifiedMismatch(st, cause)
			}
			return fault(st, cause)
		}
	case unverifiedHandOff:
		b := StoredBatch{DomainID: c.DomainID, BatchID: c.BatchID, Withdrawals: h.got}
		if err := st.withdrawals.Put(b); err != nil {
			return storeError(fmt.Sprintf("write batch %d", c.BatchID), err)
		}
	}
	// This report takes the place of one kept for the same batch.
	st.mu.Lock()
	delete(st.kept, c.BatchID)
	st.mu.Unlock()

	if h.mode == unverifiedHandOff || h.mode == compareHandOff && !h.storedVerified {
		return nil
	}
	if h.committed {
		return recordCommitted(c, st)
	}
	return recordRecovered(c, st)
}

// unverifiedMismatch settles a hand-off that differs from the stored
// unverified file against Settlement's accepted entry. A batch the
// entry matches is verified against it and replaces the file. A batch
// another member's batch made wrong is dropped. A failed read replaces
// the file with the received withdrawals, still unverified, for
// retryUnverified to check. Otherwise cause is the fault.
func (h *handOff) unverifiedMismatch(st *workerState, cause error) error {
	c := h.c
	storeLatest := func(err error) error {
		b := StoredBatch{DomainID: c.DomainID, BatchID: c.BatchID, Withdrawals: h.got}
		if perr := st.withdrawals.Put(b); perr != nil {
			return storeError(fmt.Sprintf("write batch %d", c.BatchID), perr)
		}
		log.Printf("supervisor: domain %d WARN: batch %d withdrawals differ from the stored unverified ones and Settlement cannot be read: %s; the latest are stored unverified and checked once Settlement answers", c.DomainID, c.BatchID, redactEndpointErr(st.rawURL, err))
		return nil
	}

	e, err := acceptedEntry(c.DomainID, c.BatchID, h.src, st)
	if err != nil {
		if errors.Is(err, recovery.ErrHalted) {
			return fault(st, cause)
		}
		return storeLatest(err)
	}
	diff := settlement.EntryMatches(e, c)
	switch {
	case diff == nil:
		ref, err := referenceOf(e)
		if err == nil {
			err = verifyBatch(ref, h.got)
		}
		if err != nil {
			return fault(st, fmt.Errorf("%w: domain %d batch %d withdrawals fail verification against Settlement's accepted entry: %w", ErrInconsistent, c.DomainID, c.BatchID, err))
		}
		b := StoredBatch{DomainID: c.DomainID, BatchID: c.BatchID, Verified: true, OutboxRoot: e.OutboxRoot, Withdrawals: h.got}
		if err := st.withdrawals.Put(b); err != nil {
			return storeError(fmt.Sprintf("write batch %d", c.BatchID), err)
		}
		if h.committed {
			return recordCommitted(c, st)
		}
		return recordRecovered(c, st)
	case superseded(e, c, st.pillarName):
		logSuperseded(e, c)
		return nil
	}
	recut, err := foreignBelow(h.src.Anchors, c.DomainID, c.BatchID, uint64(st.maxHeld), st.pillarName)
	switch {
	case err != nil && errors.Is(err, recovery.ErrHalted):
		return fault(st, cause)
	case err != nil:
		return storeLatest(err)
	case recut:
		logRecut(c, diff)
		return nil
	}
	return fault(st, cause)
}

// verifyBatch checks each withdrawal's position and proof against ref,
// then the totals.
func verifyBatch(ref reference, ws []StoredWithdrawal) error {
	sums := make(map[codec.AssetID]*big.Int)
	for i, w := range ws {
		m, err := codec.DecodeOutboxMessage(w.Message)
		if err != nil {
			return fmt.Errorf("withdrawal %d: %w", i, err)
		}
		asset, amount, ok := handOffAmount(m)
		if !ok {
			return fmt.Errorf("withdrawal %d is not a kind 1 or kind 2 outbox message", i)
		}
		if m.InputIndex < ref.first || m.InputIndex > ref.last {
			return fmt.Errorf("withdrawal %d has inputIndex %d, outside the batch's range [%d, %d]", i, m.InputIndex, ref.first, ref.last)
		}
		if err := codec.VerifyMerkleProof(ref.root, w.Message, w.Proof); err != nil {
			return fmt.Errorf("withdrawal %d (%d, %d) proof: %w", i, m.InputIndex, m.OutboxIndex, err)
		}
		sum, ok := sums[asset]
		if !ok {
			sum = new(big.Int)
			sums[asset] = sum
		}
		sum.Add(sum, new(big.Int).SetBytes(amount[:]))
	}
	return checkTotals(sums, ref.summary)
}

// checkTotals compares the received per-asset sums with summary's
// WithdrawalDebit. A summary asset with no withdrawal must have a zero
// debit, and an asset outside the summary must sum to zero.
func checkTotals(sums map[codec.AssetID]*big.Int, summary codec.AssetFlowSummary) error {
	seen := make(map[codec.AssetID]bool, len(summary))
	for _, e := range summary {
		got := sums[e.Asset]
		if got == nil {
			got = new(big.Int)
		}
		want := new(big.Int).SetBytes(e.WithdrawalDebit[:])
		if got.Cmp(want) != 0 {
			return fmt.Errorf("asset %x: withdrawals sum to %s, the batch's withdrawalDebit is %s", e.Asset[:], got, want)
		}
		seen[e.Asset] = true
	}
	extra := make([]codec.AssetID, 0, len(sums))
	for a, sum := range sums {
		if !seen[a] && sum.Sign() != 0 {
			extra = append(extra, a)
		}
	}
	if len(extra) == 0 {
		return nil
	}
	sort.Slice(extra, func(i, j int) bool { return bytes.Compare(extra[i][:], extra[j][:]) < 0 })
	return fmt.Errorf("asset %x: withdrawals sum to %s, the batch has no withdrawalDebit for it", extra[0][:], sums[extra[0]])
}

// keepReport keeps b, a reported batch that retryUnverified has yet to
// check, in memory: the store holds a verified file for its batchId. A
// Retract leaves it, as Settlement accepted the batch, and a later report
// of the batch takes its place. The kept batches hold at most
// ipc.MaxHandOffWithdrawals withdrawals together, and one above that is
// dropped. A restart of the supervisor restarts the worker, which reports
// its unfinalized batches again.
func keepReport(b StoredBatch, st *workerState) {
	st.mu.Lock()
	n := len(b.Withdrawals)
	for id, k := range st.kept {
		if id != b.BatchID {
			n += len(k.Withdrawals)
		}
	}
	fits := n <= ipc.MaxHandOffWithdrawals
	if fits {
		if st.kept == nil {
			st.kept = make(map[uint64]StoredBatch)
		}
		st.kept[b.BatchID] = b
	}
	st.mu.Unlock()
	if !fits {
		log.Printf("supervisor: domain %d WARN: batch %d: too many withdrawals wait for Settlement to answer; this report's are dropped, and the worker reports them again when it restarts before the batch is final", b.DomainID, b.BatchID)
	}
}

// lowestKept returns the kept batch with the lowest BatchID.
func lowestKept(st *workerState) (b StoredBatch, ok bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	for id, k := range st.kept {
		if !ok || id < b.BatchID {
			b, ok = k, true
		}
	}
	return b, ok
}

// retryUnverified checks the domain's lowest unverified stored batch, or
// the lowest kept one when that is lower, against Settlement's accepted
// entry when the schedule says a retry is due. A mismatch or an entry
// that cannot be read at all is a consistency fault. Any other failure
// is recorded on the schedule and the batch stays unverified. serve calls it before a request frame's
// reply. The submitter goroutine also reads and removes verified
// batches; the store's own lock serialises the calls. The caller holds
// no lock.
func retryUnverified(w WorkerConfig, src Sources, st *workerState) error {
	st.mu.Lock()
	due := !time.Now().Before(st.verify.after)
	st.mu.Unlock()
	if !due {
		return nil
	}

	id, found := st.withdrawals.lowestUnverified()
	b, kept := lowestKept(st)
	which := "stored"
	if kept && found && id < b.BatchID {
		kept = false
	}
	if kept {
		id, found, which = b.BatchID, true, "kept"
	}
	if !found {
		return nil
	}

	// A read that timed out earlier may have finished since: its entry
	// is used in place of a new read, so a node that always answers
	// slowly still verifies the batch.
	var done *entryResult
	st.mu.Lock()
	if st.verify.pending != nil {
		select {
		case r := <-st.verify.pending:
			st.verify.pending = nil
			done = &r
		default:
			st.mu.Unlock()
			recordRetryFailure(w.DomainID, id, which, errors.New("Settlement read still running"), st)
			return nil
		}
	}
	st.mu.Unlock()

	var e *definition.BatchEntry
	if done != nil && done.err == nil && done.e != nil && done.e.BatchId == id {
		e = done.e
	} else {
		var err error
		e, err = readEntry(w, id, src, st)
		if err != nil {
			if errors.Is(err, recovery.ErrHalted) {
				return fault(st, fmt.Errorf("%w: domain %d batch %d has no readable accepted entry: %w", ErrInconsistent, w.DomainID, id, err))
			}
			recordRetryFailure(w.DomainID, id, which, err, st)
			return nil
		}
	}

	if !kept {
		stored, ok, err := st.withdrawals.Batch(id)
		if err != nil {
			recordRetryFailure(w.DomainID, id, which, err, st)
			return nil
		}
		if !ok {
			return nil
		}
		b = stored
	}
	ref, err := referenceOf(e)
	if err == nil {
		err = verifyBatch(ref, b.Withdrawals)
	}
	if err != nil {
		stale := e.ExecutorPillar != st.pillarName
		if !stale {
			recut, ferr := foreignBelow(src.Anchors, w.DomainID, id, uint64(st.maxHeld), st.pillarName)
			if ferr != nil {
				if errors.Is(ferr, recovery.ErrHalted) {
					return fault(st, fmt.Errorf("%w: domain %d batch %d: Settlement read for the accepted batches below it: %w", ErrInconsistent, w.DomainID, id, ferr))
				}
				recordRetryFailure(w.DomainID, id, which, ferr, st)
				return nil
			}
			stale = recut
		}
		if !stale {
			return fault(st, fmt.Errorf("%w: domain %d batch %d %s withdrawals differ from Settlement's accepted entry: %w", ErrInconsistent, w.DomainID, id, which, err))
		}
		if kept {
			log.Printf("supervisor: domain %d batch %d: the report kept while Settlement could not be read is not Settlement's accepted batch (%v); another member's batch was accepted at or below it; it is dropped", w.DomainID, id, err)
		} else {
			if rerr := st.withdrawals.Remove(id); rerr != nil {
				recordRetryFailure(w.DomainID, id, which, rerr, st)
				return nil
			}
			log.Printf("supervisor: domain %d batch %d: stored unverified withdrawals are not those of Settlement's accepted batch (%v); another member's batch was accepted at or below it; the file is removed", w.DomainID, id, err)
		}
		st.mu.Lock()
		if kept {
			delete(st.kept, id)
		}
		st.verify.delay = st.verify.base
		st.verify.after = time.Now().Add(st.verify.base)
		st.verify.failing = false
		st.mu.Unlock()
		return nil
	}
	b.Verified, b.OutboxRoot = true, e.OutboxRoot
	if err := st.withdrawals.Put(b); err != nil {
		recordRetryFailure(w.DomainID, id, which, err, st)
		return nil
	}

	st.mu.Lock()
	if kept {
		delete(st.kept, id)
	}
	st.verify.delay = st.verify.base
	st.verify.after = time.Now().Add(st.verify.base)
	st.verify.failing = false
	st.mu.Unlock()
	return nil
}

// recordRetryFailure doubles the retry wait up to the cap, pushes the
// next retry out by it and logs the first failure of a run. which says
// whether the withdrawals are the stored or the kept ones.
func recordRetryFailure(domainID uint32, batchID uint64, which string, err error, st *workerState) {
	st.mu.Lock()
	v := &st.verify
	v.delay = min(2*v.delay, v.max)
	v.after = time.Now().Add(v.delay)
	first := !v.failing
	v.failing = true
	delay := v.delay
	st.mu.Unlock()
	if first {
		log.Printf("supervisor: domain %d WARN: batch %d %s withdrawals still unverified: %s; retrying in %s", domainID, batchID, which, redactEndpointErr(st.rawURL, err), delay)
	}
}

// readEntry reads batchID's accepted entry, waiting at most
// st.verify.timeout. A read that times out keeps running and its
// channel is kept in st.verify.pending.
func readEntry(w WorkerConfig, batchID uint64, src Sources, st *workerState) (*definition.BatchEntry, error) {
	st.mu.Lock()
	if e := st.accepted; e != nil && e.BatchId == batchID {
		st.mu.Unlock()
		return e, nil
	}
	timeout := st.verify.timeout
	st.mu.Unlock()

	ch := make(chan entryResult, 1)
	go func() {
		e, err := src.Anchors.AcceptedEntry(w.DomainID, batchID)
		ch <- entryResult{e: e, err: err}
	}()

	var expired <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		expired = t.C
	}
	select {
	case r := <-ch:
		return r.e, r.err
	case <-expired:
		st.mu.Lock()
		st.verify.pending = ch
		st.mu.Unlock()
		return nil, fmt.Errorf("Settlement read timed out after %s", timeout)
	}
}
