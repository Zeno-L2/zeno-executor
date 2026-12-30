package supervisor

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"reflect"
	"sync"
	"time"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// submitPoll is the wait between two submitter steps.
const submitPoll = time.Second

// alertDepths is the factor of confirmationDepth after which an unconfirmed send, or a domain
// whose Settlement cursor stays below the supervisor's mark, needs the operator.
const alertDepths = 10

// rejectAlert is the number of consecutive rejections of one batch
// after which the domain's status shows an error, and of one
// withdrawal's relay after which the withdrawal is skipped.
const rejectAlert = 5

// The submitter's lanes. Each holds at most one unresolved send:
// laneBatch the SubmitBatch sends, laneWithdrawal the RelayMessage and
// ReleaseWithdrawals sends. A record whose method this build cannot
// read is in laneBatch.
const (
	laneBatch = iota
	laneWithdrawal
)

// lane returns the lane of r's send.
func lane(r SendRecord) int {
	if r.Method == definition.SettlementRelayMessageMethodName || r.Method == definition.SettlementReleaseWithdrawalsMethodName {
		return laneWithdrawal
	}
	return laneBatch
}

// SendNode is the node the submitter builds, publishes and follows sends through. *znnd.Client
// implements it.
type SendNode interface {
	blockNode
	PublishRawTransaction(b *nom.AccountBlock) error
	SendStatus(hash types.Hash) (znnd.SendStatus, error)
	AccountBlockAtHeight(addr types.Address, height uint64) (*nom.AccountBlock, error)
}

var _ SendNode = (*znnd.Client)(nil)

// Outcome is how a send ended.
type Outcome string

const (
	OutcomeAccepted           Outcome = "accepted"
	OutcomeRejected           Outcome = "rejected"
	OutcomeDropped            Outcome = "dropped"
	OutcomeSuperseded         Outcome = "superseded"
	OutcomeSupersededByMember Outcome = "superseded: another member's batch" // a batch send whose batchId Settlement filled with another pillar's batch
	OutcomeReceived           Outcome = "received"                           // a ReleaseWithdrawals send Settlement received, whatever its result
	OutcomeAbandoned          Outcome = "abandoned: domain halted"           // the domain halted before the outcome was known

	OutcomeRelayPaused Outcome = "rejected: relay paused" // a relay Settlement did not register while a relay pause overlapped its send
)

// SendRecord is one send from the executor address.
type SendRecord struct {
	DomainID    uint32     `json:"domainId"`
	Method      string     `json:"method"`                 // definition.SettlementSubmitBatchMethodName, SettlementRelayMessageMethodName or SettlementReleaseWithdrawalsMethodName
	BatchID     uint64     `json:"batchId"`                // the batch a SubmitBatch or RelayMessage send names; 0 for ReleaseWithdrawals
	Height      uint64     `json:"accountHeight"`          // the block's height on the executor address's account chain
	Hash        types.Hash `json:"hash"`                   // names the block built or adopted; not authoritative for which copy Settlement accepted
	DataHash    types.Hash `json:"dataHash"`               // types.NewHash (SHA3-256) of the block's Data
	OutboxID    types.Hash `json:"outboxId"`               // the withdrawal a RelayMessage send registers; zero otherwise
	DataHex     string     `json:"data,omitempty"`         // the block's Data as hex; a re-priced copy is built from it
	PreviousHex string     `json:"previousHash,omitempty"` // the block's PreviousHash as hex, which a re-priced copy keeps
	Outcome     Outcome    `json:"outcome,omitempty"`      // empty while unresolved
}

// SubmitterStatus is the submitter's state for an operator.
type SubmitterStatus struct {
	Last  *SendRecord // the latest send, OutcomeAbandoned included; nil before the first
	Error string      // why submission needs the operator now; empty when nothing does
}

// sendLog records each send before it is published, and its outcome once known.
type sendLog interface {
	Sent(r SendRecord) error
	Resolved(r SendRecord) error // r.Outcome is set (OutcomeAbandoned included); r.Hash names the send
	Last() (SendRecord, bool)
	// Unresolved returns each lane's latest record when it has no outcome,
	// laneBatch first.
	Unresolved() []SendRecord
}

// memLog is a sendLog that keeps in memory the latest record and each
// lane's latest record. It never returns an error.
type memLog struct {
	mu     sync.Mutex
	last   SendRecord
	ok     bool
	lanes  [2]SendRecord
	inLane [2]bool
}

func (l *memLog) Sent(r SendRecord) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last, l.ok = r, true
	l.lanes[lane(r)], l.inLane[lane(r)] = r, true
	return nil
}

// Resolved replaces the latest record, and each lane's, whose hash is
// r's.
func (l *memLog) Resolved(r SendRecord) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ok && l.last.Hash == r.Hash {
		l.last = r
	}
	for i := range l.lanes {
		if l.inLane[i] && l.lanes[i].Hash == r.Hash {
			l.lanes[i] = r
		}
	}
	return nil
}

func (l *memLog) Last() (SendRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last, l.ok
}

func (l *memLog) Unresolved() []SendRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []SendRecord
	for i := range l.lanes {
		if l.inLane[i] && l.lanes[i].Outcome == "" {
			out = append(out, l.lanes[i])
		}
	}
	return out
}

// laneRecord returns lane i's latest record and whether it has one.
func (l *memLog) laneRecord(i int) (SendRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lanes[i], l.inLane[i]
}

// unresolvedSend is the submitter's pending send for a domain, as workerState holds it.
type unresolvedSend struct {
	batchID   uint64
	retracted bool // a Retract covered batchID after the send was marked
}

// sendCheck is what one check of a send found.
type sendCheck struct {
	Outcome     Outcome           // empty while the send is pending
	Other       types.Hash        // the block at the send's height; set with OutcomeSuperseded
	Unconfirmed bool              // the send or its Settlement receive is not yet in a momentum
	Age         uint64            // momenta from the send's acknowledged momentum to the node's frontier; set with Unconfirmed
	Pooled      *nom.AccountBlock // the block holding the send's height, the send or a copy, while no momentum holds it; set with Unconfirmed
	Frontier    *nom.Momentum     // the node's frontier momentum; set with Unconfirmed
	Fault       error             // wraps ErrInconsistent: a contradiction for r.DomainID

	Received      types.Hash // the block whose receive a momentum holds, the send or a copy; zero while Unconfirmed and with an Outcome that comes from no receive
	ReceiveHeight uint64     // the momentum height of that receive
}

// resolveSend checks the send r names, from r and reads of the node and Settlement alone. An
// error is an outage or an inconsistent read, and the send stays pending.
func resolveSend(node SendNode, anchors AnchorSource, executor types.Address, pillarName string, r SendRecord) (sendCheck, error) {
	ss, err := node.SendStatus(r.Hash)
	if err != nil {
		return sendCheck{}, err
	}

	var blk, pooled *nom.AccountBlock
	unconfirmed := false
	switch {
	case ss.Block != nil && !ss.Received:
		blk, unconfirmed = ss.Block, true

	case ss.Block == nil:
		// No momentum holds the send. The node's account chain says whether the send is still
		// pooled, replaced, or gone.
		f, err := node.FrontierAccountBlock(executor)
		if err != nil {
			return sendCheck{}, err
		}
		switch {
		case f == nil || f.Height < r.Height:
			return sendCheck{Outcome: OutcomeDropped}, nil
		case f.Height == r.Height:
			blk = f
		default:
			blk, err = node.AccountBlockAtHeight(executor, r.Height)
			if err != nil {
				return sendCheck{}, err
			}
			if blk == nil {
				return sendCheck{}, fmt.Errorf("supervisor: znnd reported frontier height %d for %s but no block at height %d", f.Height, executor, r.Height)
			}
		}

		switch {
		case blk.Hash == r.Hash:
			unconfirmed, pooled = true, blk
		case blk.ToAddress == types.SettlementContract && types.NewHash(blk.Data) == r.DataHash:
			// A copy of the send holds the account height. It is followed through its own status.
			cs, err := node.SendStatus(blk.Hash)
			if err != nil {
				return sendCheck{}, err
			}
			if cs.Block != nil && cs.Received {
				ss = cs
			} else {
				unconfirmed = true
				if cs.Block == nil {
					pooled = blk
				}
			}
		default:
			return sendCheck{Outcome: OutcomeSuperseded, Other: blk.Hash}, nil
		}
	}

	if unconfirmed {
		m, err := node.FrontierMomentum()
		if err != nil {
			return sendCheck{}, err
		}
		var age uint64
		if m.Height > blk.MomentumAcknowledged.Height {
			age = m.Height - blk.MomentumAcknowledged.Height
		}
		return sendCheck{Unconfirmed: true, Age: age, Pooled: pooled, Frontier: m}, nil
	}
	ck, err := readOutcome(anchors, pillarName, r, ss)
	if err == nil {
		ck.Received, ck.ReceiveHeight = ss.Block.Hash, ss.ReceiveHeight
	}
	return ck, err
}

// readOutcome decides a send whose receive is in a momentum, by comparing the commitment in the
// send's Data with what Settlement holds at the confirmed height.
func readOutcome(anchors AnchorSource, pillarName string, r SendRecord, ss znnd.SendStatus) (sendCheck, error) {
	if h := types.NewHash(ss.Block.Data); h != r.DataHash {
		return sendCheck{}, fmt.Errorf("supervisor: znnd returned send %s whose data hash %s differs from the record's %s", ss.Block.Hash, h, r.DataHash)
	}
	switch r.Method {
	case definition.SettlementRelayMessageMethodName:
		return relayOutcome(anchors, r, ss)
	case definition.SettlementReleaseWithdrawalsMethodName:
		return releaseOutcome(anchors, r, ss)
	}
	// A commitment this build cannot unpack or decode (another build's codec version) leaves c
	// zero and skips only the comparison with Settlement's accepted entry.
	var c codec.BatchCommitment
	var undecodable error
	var p struct{ Commitment []byte }
	if err := definition.ABISettlement.UnpackMethod(&p, definition.SettlementSubmitBatchMethodName, ss.Block.Data); err != nil {
		undecodable = err
	} else if c, err = codec.DecodeBatchCommitment(p.Commitment); err != nil {
		undecodable = err
	}

	t, err := anchors.Tip(r.DomainID)
	if err != nil {
		if errors.Is(err, recovery.ErrHalted) {
			return sendCheck{Fault: fmt.Errorf("%w: domain %d: Settlement read for batch %d's outcome: %w", ErrInconsistent, r.DomainID, r.BatchID, err)}, nil
		}
		return sendCheck{}, err
	}
	if t.Height < ss.ReceiveHeight {
		return sendCheck{}, nil
	}
	// A receive executed while nextBatchId was not B cannot have accepted B.
	if t.NextBatchID <= r.BatchID {
		return sendCheck{Outcome: OutcomeRejected}, nil
	}

	e := t.Prev
	if t.NextBatchID != r.BatchID+1 {
		e, err = anchors.AcceptedEntry(r.DomainID, r.BatchID)
		if err != nil {
			if errors.Is(err, recovery.ErrHalted) {
				return sendCheck{Fault: fmt.Errorf("%w: domain %d: Settlement read for batch %d's outcome: %w", ErrInconsistent, r.DomainID, r.BatchID, err)}, nil
			}
			return sendCheck{}, err
		}
	}
	// Settlement took another pillar's batch at this batchId, so this
	// send was not the one accepted, whatever its content.
	if e.ExecutorPillar != pillarName {
		return sendCheck{Outcome: OutcomeSupersededByMember}, nil
	}
	if undecodable != nil {
		log.Printf("supervisor: domain %d INFO: batch %d: send %s carries a commitment this build cannot decode (%v); recorded accepted from Settlement's nextBatchId %d without comparing its accepted entry", r.DomainID, r.BatchID, ss.Block.Hash, undecodable, t.NextBatchID)
		return sendCheck{Outcome: OutcomeAccepted}, nil
	}
	if err := settlement.EntryMatches(e, c); err != nil {
		return sendCheck{Outcome: OutcomeRejected, Fault: fmt.Errorf("%w: domain %d batch %d differs from Settlement's accepted entry: %w", ErrInconsistent, r.DomainID, r.BatchID, err)}, nil
	}
	return sendCheck{Outcome: OutcomeAccepted}, nil
}

// retryState is a batch's backoff after a rejection or a dropped send.
type retryState struct {
	batchID uint64
	delay   time.Duration
	until   time.Time
	dropped uint64 // the account height of this batch's latest dropped send; 0 when none

	rejections int  // consecutive rejected outcomes of batchID
	plasma     bool // the latest backoff followed a build that lacked plasma
}

// pendingSend is a lane's unresolved send.
type pendingSend struct {
	slot       int // -1 when the send's domain is not configured
	r          SendRecord
	alerted    bool
	unreadable error  // why this build cannot read the restored record; nil for every other send
	pricedAt   uint64 // the frontier momentum height reprice last checked this send at; 0 before the first check
}

// submitter sends each domain's held batches and withdrawal work from
// the executor address, with at most one unresolved send per lane, and
// follows each send to its outcome. Only its own goroutine calls step;
// mu guards the status texts and the log that SubmitterStatus reads.
type submitter struct {
	s         *Supervisor
	log       sendLog
	poll      time.Duration
	warnEvery time.Duration
	now       func() time.Time

	pending [2]*pendingSend // each lane's unresolved send; nil when the lane has none
	next    int             // the slot a pick pass starts at
	retry   map[uint32]*retryState
	below   map[uint32]uint64    // the view height at which a domain's cursor was first seen below its mark
	warned  map[string]time.Time // when each rate-limited line was last logged

	// waitAt is the Settlement height at which each domain's last
	// pass waited: on a pause, on its standing, or for its proposer
	// turn. The wait for the worker to follow is recorded in following.
	waitAt map[uint32]uint64

	// leftAt is the Settlement height at which each domain's relay walk
	// last left a batch. stalled names, per domain, the pillar whose
	// batch this executor last took over; its later batches are taken
	// over once overdue from finality.
	leftAt  map[uint32]uint64
	stalled map[uint32]string

	// following holds, per domain, the batch visit waits on for the
	// worker to follow another member's accepted batch, the Settlement
	// height at which that wait began and the height of its latest
	// pass, and whether its status was logged.
	following map[uint32]*followWait

	settled   map[types.Hash]uint64 // the blocks whose receive gave an outcome since the start, with its height
	abandoned map[types.Hash]bool   // the sends that ended OutcomeAbandoned since the start

	plasmaHeld bool                           // the current pick's batch pass found a batch waiting out a backoff after its build lacked plasma
	skipped    map[uint32]map[types.Hash]bool // each domain's withdrawals whose relay this executor skips; kept until the executor restarts
	passed     map[uint32]map[uint64]bool     // each domain's batches whose relay walk ended with a skipped withdrawal; their files are kept, and the walk passes over them until the executor restarts

	wnext        int                    // the slot the withdrawal pass starts at
	relays       map[uint32]*relayBatch // each domain's cached relay batch
	relayRetry   map[uint32]*relayRetry // each domain's relay backoff
	releaseRetry map[uint32]*relayRetry // each domain's release backoff after a failed build; id is zero

	mu         sync.Mutex
	alertText  [2]string // each lane's unconfirmed-send alert, indexed by lane
	plasmaText string
	logText    string // why sending stopped after a log write failed; empty otherwise
}

func newSubmitter(s *Supervisor) *submitter {
	return &submitter{
		s:         s,
		log:       &memLog{},
		poll:      submitPoll,
		warnEvery: time.Minute,
		now:       time.Now,
		retry:     make(map[uint32]*retryState),
		below:     make(map[uint32]uint64),
		warned:    make(map[string]time.Time),
		waitAt:    make(map[uint32]uint64),
		following: make(map[uint32]*followWait),
		leftAt:    make(map[uint32]uint64),
		stalled:   make(map[uint32]string),
		settled:   make(map[types.Hash]uint64),
		abandoned: make(map[types.Hash]bool),

		skipped: make(map[uint32]map[types.Hash]bool),
		passed:  make(map[uint32]map[uint64]bool),

		relays:       make(map[uint32]*relayBatch),
		relayRetry:   make(map[uint32]*relayRetry),
		releaseRetry: make(map[uint32]*relayRetry),
	}
}

// run steps the submitter, waiting u.poll between steps, until ctx ends.
func (u *submitter) run(ctx context.Context) {
	for ctx.Err() == nil {
		u.step(ctx)
		t := time.NewTimer(u.poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

// step checks each lane's unresolved send once, lower account height
// first, then picks a new send for the lanes that had none at the
// step's start. A send an earlier check in the step ended is not
// checked. It stops at the next slot visit, or before recording a
// send, once ctx is done.
func (u *submitter) step(ctx context.Context) {
	busy := u.pending
	ps := busy
	if ps[0] != nil && ps[1] != nil && ps[1].r.Height < ps[0].r.Height {
		ps[0], ps[1] = ps[1], ps[0]
	}
	for _, p := range ps {
		if p != nil && u.pending[lane(p.r)] == p {
			u.check(p)
		}
	}
	u.pick(ctx, busy)
}

func (u *submitter) threshold() uint64 {
	return alertDepths * u.s.cfg.ConfirmationDepth
}

// warnf logs the line unless key was logged within u.warnEvery.
func (u *submitter) warnf(key, format string, args ...any) {
	now := u.now()
	if last, ok := u.warned[key]; ok && now.Sub(last) < u.warnEvery {
		return
	}
	u.warned[key] = now
	log.Printf(format, args...)
}

// outage logs a node or Settlement read failure, at most once per u.warnEvery.
func (u *submitter) outage(err error) {
	u.warnf("outage", "supervisor: WARN: submitter: znnd node at %s: %q; retrying", redactEndpoint(u.s.cfg.ZnndEndpoint), u.redactErr(err))
}

// redactErr returns err's text with the request URL of a failed node call replaced by the
// endpoint's scheme and host, so userinfo, path and query never reach the log.
func (u *submitter) redactErr(err error) string {
	return redactEndpointErr(u.s.cfg.ZnndEndpoint, err)
}

// halt halts the domain with err, which wraps ErrInconsistent, and logs it when it is the
// domain's first fault.
func (u *submitter) halt(st *workerState, domainID uint32, err error) {
	if haltDomain(st, err) {
		log.Printf("supervisor: domain %d %v", domainID, err)
	}
}

// pick sends at most one new block. The batch pass runs first when the
// batch lane had no unresolved send at the step's start. The withdrawal
// pass runs only when the batch pass sent nothing, the withdrawal lane
// had no unresolved send at the step's start, and no batch waits out a
// backoff because its build lacked plasma. No pass runs for a lane that
// followForgotten filled during the step.
func (u *submitter) pick(ctx context.Context, busy [2]*pendingSend) {
	if u.stopped() {
		return
	}
	u.plasmaHeld = false
	if busy[laneBatch] == nil && u.pending[laneBatch] == nil {
		u.batchPass(ctx)
		if u.pending[laneBatch] != nil {
			return
		}
	}
	if busy[laneWithdrawal] != nil || u.pending[laneWithdrawal] != nil || u.plasmaHeld || ctx.Err() != nil || u.stopped() {
		return
	}
	u.withdrawalPass(ctx)
}

// stopped reports whether sending stopped after a log write failed.
func (u *submitter) stopped() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.logText != ""
}

// batchPass visits every slot once, from u.next, and sends for the
// first domain that is ready.
func (u *submitter) batchPass(ctx context.Context) {
	n := len(u.s.slots)
	start := u.next
	for k := 0; k < n; k++ {
		if ctx.Err() != nil {
			return
		}
		if u.visit(ctx, (start+k)%n) {
			return
		}
	}
}

// visit applies the guard to slot i and sends its batch when the guard passes. It reports
// whether the pass ends.
func (u *submitter) visit(ctx context.Context, i int) bool {
	s := u.s
	sl := s.slots[i]
	st := sl.st
	d := sl.w.DomainID

	s.mu.Lock()
	state := sl.state
	s.mu.Unlock()
	if state == StateHalted || state == StateConfigError {
		return false
	}
	st.mu.Lock()
	faulted := st.fault != ""
	st.mu.Unlock()
	if faulted {
		return false
	}

	t, err := s.src.Anchors.Tip(d)
	if err != nil {
		if errors.Is(err, recovery.ErrHalted) {
			u.halt(st, d, fmt.Errorf("%w: domain %d: Settlement read for submission: %w", ErrInconsistent, d, err))
		} else {
			u.outage(err)
		}
		return false
	}

	// The Tip read raises the mark like any confirmed-height read, so a
	// later read below it is a lagging node and fails the guard. No
	// batch send is pending here, so the raise cannot prune a batch
	// whose outcome is unresolved.
	n := t.NextBatchID
	st.mu.Lock()
	mark := raiseNext(st, n)
	c, ok := st.commitments[n]
	st.mu.Unlock()

	if n < mark {
		u.warnf(fmt.Sprintf("next-%d", d), "supervisor: domain %d WARN: znnd node at %s reported nextBatchId %d, below the observed %d; keeping the observed value", d, redactEndpoint(s.cfg.ZnndEndpoint), n, mark)
		u.stall(st, d, t.Height, n, mark)
		return false
	}
	delete(u.below, d)
	st.mu.Lock()
	st.submitError = ""
	st.mu.Unlock()

	if r := u.retry[d]; r != nil && n > r.batchID {
		u.dropRetry(st, d)
	}
	if r := u.retry[d]; r != nil && u.now().Before(r.until) {
		if r.plasma {
			u.plasmaHeld = true
		}
		return false
	}

	if !ok || !t.HaveInput {
		return false
	}
	prev := types.ZeroHash
	if t.Prev != nil {
		prev = t.Prev.PostStateRoot
	}
	// Another member's accepted batch replaced this executor's held
	// batches, or the worker re-cut from a view that lacked it. The
	// worker follows Settlement's batches and retracts the held ones,
	// so the supervisor waits for it. A wait at one confirmed height
	// is not read again.
	if (t.FirstInput != c.FirstInputSeq || c.PreStateRoot != prev) && t.Prev != nil {
		follow := t.Prev.ExecutorPillar != s.cfg.PillarName
		if w := u.following[d]; !follow && w != nil && w.batch == n && w.at == t.Height {
			follow = true
		}
		if !follow {
			var err error
			follow, err = foreignBelow(s.src.Anchors, d, n, uint64(st.maxHeld), s.cfg.PillarName)
			if err != nil {
				if errors.Is(err, recovery.ErrHalted) {
					u.halt(st, d, fmt.Errorf("%w: domain %d: Settlement read for submission: %w", ErrInconsistent, d, err))
				} else {
					u.outage(err)
				}
				return false
			}
		}
		if follow {
			u.waitFollow(st, d, n, t.Height)
			u.warnf(fmt.Sprintf("follow-%d", d), "supervisor: domain %d batch %d waits (Settlement at height %d): the held batch does not extend Settlement's batch %d, and another member's batch was accepted at or below it; waiting for the worker to follow it", d, n, t.Height, n-1)
			return false
		}
	}
	delete(u.following, d)
	if t.FirstInput != c.FirstInputSeq {
		u.halt(st, d, fmt.Errorf("%w: domain %d batch %d starts at input %d, but Settlement's next input is %d", ErrInconsistent, d, n, c.FirstInputSeq, t.FirstInput))
		return false
	}
	if c.PreStateRoot != prev {
		u.halt(st, d, fmt.Errorf("%w: domain %d batch %d preStateRoot %s differs from Settlement's previous postStateRoot %s", ErrInconsistent, d, n, c.PreStateRoot, prev))
		return false
	}
	data, err := batchData(c)
	if err != nil {
		u.halt(st, d, fmt.Errorf("%w: domain %d batch %d cannot be encoded for submission: %w", ErrInconsistent, d, n, err))
		return false
	}

	// A pause, standing or turn answer read at one confirmed height
	// cannot change, so a domain that waited at this height is not
	// read again until the height moves. A pass that reads drops the
	// entry first, so only a gate or turn wait in this pass records
	// one. An ownership block or a failed read records nothing: the
	// next pass reads again, and an ownership block sets the submit
	// error again after the clear above.
	if w, ok := u.waitAt[d]; ok && w == t.Height {
		return false
	}
	delete(u.waitAt, d)
	g, err := s.src.Anchors.Gates(d, s.cfg.PillarName, s.cfg.ExecutorAddress)
	if err != nil {
		u.outage(err)
		return false
	}
	if why := ownerBlock(g, s.cfg.ExecutorAddress, s.cfg.PillarName); why != "" {
		st.mu.Lock()
		st.submitError = why
		st.mu.Unlock()
		u.warnf(fmt.Sprintf("owner-%d", d), "supervisor: domain %d ERROR: submitter: batch %d not sent (Settlement at height %d): %s", d, n, g.Height, why)
		return false
	}
	if why := gateBlock(g, d, s.cfg.ExecutorAddress, s.cfg.PillarName); why != "" {
		u.waitAt[d] = g.Height
		u.warnf(fmt.Sprintf("gate-%d", d), "supervisor: WARN: submitter: domain %d batch %d not sent (Settlement at height %d): %s; checking again", d, n, g.Height, why)
		return false
	}
	if g.FallbackDelay != 0 && g.FallbackDelay <= s.cfg.ConfirmationDepth+2 {
		u.warnf(fmt.Sprintf("budget-%d", d), "supervisor: domain %d WARN: confirmationDepth %d leaves no time to submit in a turn: Settlement's fallback delay is %d momenta; lower confirmationDepth well below it", d, s.cfg.ConfirmationDepth, g.FallbackDelay)
	}
	if why := turnBlock(g, s.cfg.PillarName); why != "" {
		u.waitAt[d] = g.Height
		u.warnf(fmt.Sprintf("turn-%d", d), "supervisor: domain %d batch %d waits (Settlement at height %d): %s; checking again", d, n, g.Height, why)
		return false
	}
	if g.Primary != s.cfg.PillarName {
		log.Printf("supervisor: domain %d batch %d: sending in the fallback (Settlement at height %d); the primary is %q", d, n, g.Height, g.Primary)
	}

	return u.send(ctx, i, t, c, data)
}

// ownerBlock returns why this executor may send no batch for
// pillarName: another pillar's executor-set member holds its address,
// so Settlement would attribute its batches to that pillar. It returns
// "" when no member or pillarName's own member holds the address.
func ownerBlock(g settlement.Gates, executor types.Address, pillarName string) string {
	if g.Holder == "" || g.Holder == pillarName {
		return ""
	}
	return fmt.Sprintf("executor address %s is held by pillar %q's executor-set member, so Settlement would attribute this executor's batches to %q, not to the configured pillar %q; register a new executor address for pillar %q and configure the executor with it", executor, g.Holder, g.Holder, pillarName, pillarName)
}

// turnBlock returns why pillarName may not submit the domain's next
// batch at g.Height, or "" when it is the primary or the fallback is
// open.
func turnBlock(g settlement.Gates, pillarName string) string {
	if g.Primary == pillarName || g.FallbackOpen {
		return ""
	}
	return fmt.Sprintf("pillar %q is not the primary (the primary is %q) and the fallback is not open", pillarName, g.Primary)
}

// gateBlock returns why g forbids a send for domainID now, or "" when it allows one.
func gateBlock(g settlement.Gates, domainID uint32, executor types.Address, pillarName string) string {
	switch {
	case g.GlobalPause:
		return "Settlement's global submit pause is set"
	case g.DomainPause:
		return fmt.Sprintf("Settlement's submit pause for domain %d is set", domainID)
	case g.Member == nil:
		return fmt.Sprintf("pillar %q has no executor-set member", pillarName)
	case g.Member.ExecutorAddress != executor:
		return fmt.Sprintf("pillar %q's executor-set member names %s, not this executor's %s", pillarName, g.Member.ExecutorAddress, executor)
	case g.Member.Status != definition.ExecutorStatusActive:
		return fmt.Sprintf("pillar %q's executor-set member has status %d, not active", pillarName, g.Member.Status)
	case !g.PillarActive:
		return fmt.Sprintf("pillar %q is not an active pillar", pillarName)
	}
	return ""
}

// stall records that domain d's Settlement cursor n is below the mark, and raises the domain's
// error status once the view has stayed there for the threshold.
func (u *submitter) stall(st *workerState, d uint32, height, n, mark uint64) {
	start, ok := u.below[d]
	if !ok {
		start = height
		u.below[d] = height
	}
	if height < start+u.threshold() {
		return
	}
	text := fmt.Sprintf("Settlement's nextBatchId %d stayed below the observed %d for %d momenta: the znnd node is lagging, or a reorg deeper than confirmationDepth undid accepted batches the supervisor no longer holds; check the node, then restart the executor; after such a reorg, move the submission log files aside first, because a restart reads the observed value back from them", n, mark, height-start)
	st.mu.Lock()
	st.submitError = text
	st.mu.Unlock()
	u.warnf(fmt.Sprintf("stall-%d", d), "supervisor: domain %d ERROR: %s", d, text)
}

// followWait is a domain's wait for the worker to follow another
// member's accepted batch.
type followWait struct {
	batch, since uint64
	at           uint64 // the height of the latest pass that waited
	logged       bool
}

// waitFollow records that domain d's batch n waits at height for the
// worker to follow, and sets the domain's submit error once the wait
// has lasted the threshold.
func (u *submitter) waitFollow(st *workerState, d uint32, n, height uint64) {
	w := u.following[d]
	if w == nil || w.batch != n {
		u.following[d] = &followWait{batch: n, since: height, at: height}
		return
	}
	w.at = height
	if height < w.since+u.threshold() {
		return
	}
	text := fmt.Sprintf("batch %d has waited %d momenta for the worker to follow another member's accepted batch: the held batch does not extend Settlement's batch %d; check the worker's log for a halt or a re-cut, then restart the executor", n, height-w.since, n-1)
	st.mu.Lock()
	st.submitError = text
	st.mu.Unlock()
	if !w.logged {
		w.logged = true
		log.Printf("supervisor: domain %d ERROR: %s", d, text)
	}
}

// send adopts or builds the block that carries c, records it and publishes it. It reports whether
// the pass ends.
func (u *submitter) send(ctx context.Context, i int, t settlement.Tip, c codec.BatchCommitment, data []byte) bool {
	s := u.s
	sl := s.slots[i]
	st := sl.st
	d := sl.w.DomainID
	n := t.NextBatchID
	executor := s.cfg.ExecutorAddress
	dh := types.NewHash(data)

	var b *nom.AccountBlock
	adopted := false
	readFrontier := false
	var f *nom.AccountBlock
	if r := u.retry[d]; r != nil && r.dropped > 0 {
		var err error
		f, err = s.src.Node.FrontierAccountBlock(executor)
		if err != nil {
			u.outage(err)
			return true
		}
		readFrontier = true
		if f != nil && r.dropped <= f.Height {
			blk, err := s.src.Node.AccountBlockAtHeight(executor, r.dropped)
			if err != nil {
				u.outage(err)
				return true
			}
			if blk == nil {
				u.outage(fmt.Errorf("supervisor: znnd reported frontier height %d for %s but no block at height %d", f.Height, executor, r.dropped))
				return true
			}
			if blk.ToAddress == types.SettlementContract && types.NewHash(blk.Data) == dh && u.settled[blk.Hash] == 0 {
				b, adopted = blk, true
			}
		}
	}

	if !adopted {
		now, ends, err := u.followForgotten()
		if err != nil {
			u.outage(err)
		}
		if ends || err != nil {
			return true
		}
		b, err = buildSend(s.src.Node, s.key, s.cfg.NetworkName, data)
		if err != nil {
			if errors.Is(err, errInsufficientPlasma) {
				u.mu.Lock()
				u.plasmaText = err.Error()
				u.mu.Unlock()
				u.warnf("plasma", "supervisor: WARN: submitter: domain %d batch %d: %s; retrying", d, n, err.Error())
			} else {
				u.outage(err)
			}
			// The domain waits out its batch backoff and the pass moves on, so a build
			// that keeps failing cannot starve the other domains.
			rs := u.backoff(d, n)
			rs.plasma = errors.Is(err, errInsufficientPlasma)
			if rs.plasma {
				u.plasmaHeld = true
			}
			u.next = (i + 1) % len(s.slots)
			return false
		}
		u.mu.Lock()
		u.plasmaText = ""
		u.mu.Unlock()
		if u.frontierMoved(now, b) || readFrontier && u.frontierMoved(f, b) {
			return true
		}
		if o := u.pending[laneWithdrawal]; o != nil && b.Height <= o.r.Height {
			u.laneFrontier(b, o)
			return true
		}
	}

	if ctx.Err() != nil {
		return true
	}
	s.mu.Lock()
	state := sl.state
	s.mu.Unlock()
	st.mu.Lock()
	if state == StateHalted || state == StateConfigError || st.fault != "" {
		// The domain halted while the send was built; a halted domain publishes nothing.
		st.mu.Unlock()
		return false
	}
	held, ok := st.commitments[n]
	if !ok || !reflect.DeepEqual(held, c) {
		// A Retract or re-announce changed the batch; the next pass re-reads it.
		st.mu.Unlock()
		return false
	}
	st.unresolved = &unresolvedSend{batchID: n}
	st.mu.Unlock()

	r := SendRecord{
		DomainID:    d,
		Method:      definition.SettlementSubmitBatchMethodName,
		BatchID:     n,
		Height:      b.Height,
		Hash:        b.Hash,
		DataHash:    dh,
		DataHex:     hex.EncodeToString(data),
		PreviousHex: b.PreviousHash.String(),
	}
	if err := u.log.Sent(r); err != nil {
		st.mu.Lock()
		st.unresolved = nil
		st.mu.Unlock()
		u.logFailed(err)
		return true
	}

	switch {
	case adopted:
		log.Printf("supervisor: domain %d batch %d: following send %s at account height %d, already on the node", d, n, b.Hash, b.Height)
	default:
		if err := s.src.Node.PublishRawTransaction(b); err != nil {
			// The failed publish may still have reached the pool, so the send is followed anyway.
			// The batch's backoff paces the attempts, and so these lines.
			log.Printf("supervisor: domain %d batch %d: publishing %s failed: %q; following it", d, n, b.Hash, u.redactErr(err))
		} else {
			log.Printf("supervisor: domain %d batch %d: sent %s at account height %d", d, n, b.Hash, b.Height)
		}
	}

	u.pending[laneBatch] = &pendingSend{slot: i, r: r}
	u.next = (i + 1) % len(s.slots)
	return true
}

// followForgotten looks for a send of this executor that the node still
// pools and no lane follows, and follows the lowest whose lane is free. A
// node that lags can make the submitter take such a send for dropped. A
// new send is built on the node's account frontier, so it would wait
// behind that one, and under dynamic plasma for as long as the forgotten
// send pays less than the fusion price, since only a send that is followed
// is re-priced. A send abandoned since the start is left alone. A node
// that has no momentum for a send whose receive was read since the start
// is behind, which is an error, unless its frontier is threshold momenta
// above that receive: then a reorg took the receive back. It reports
// whether it follows one now. Both passes call it before they build, and
// what they build has to stand on frontier, the account frontier it read.
// reprice calls it for a block that keeps a followed send waiting.
func (u *submitter) followForgotten() (frontier *nom.AccountBlock, follows bool, err error) {
	s := u.s
	frontier, err = s.src.Node.FrontierAccountBlock(s.cfg.ExecutorAddress)
	if err != nil {
		return nil, false, err
	}
	var found *SendRecord
	for b := frontier; b != nil; {
		ss, err := s.src.Node.SendStatus(b.Hash)
		if err != nil {
			return nil, false, err
		}
		if ss.Block != nil {
			break
		}
		if h := u.settled[b.Hash]; h != 0 {
			m, err := s.src.Node.FrontierMomentum()
			if err != nil {
				return nil, false, err
			}
			if m.Height < h+u.threshold() {
				return nil, false, fmt.Errorf("supervisor: znnd has no momentum for send %s of %s at height %d, whose receive was read in momentum %d", b.Hash, s.cfg.ExecutorAddress, b.Height, h)
			}
		}
		if r, ok := sendRecordOf(s.key, b); ok && u.pending[lane(r)] == nil && !u.abandoned[r.Hash] {
			found = &r
		}
		height := b.Height - 1
		if height == 0 {
			break
		}
		if b, err = s.src.Node.AccountBlockAtHeight(s.cfg.ExecutorAddress, height); err != nil {
			return nil, false, err
		}
		if b == nil {
			return nil, false, fmt.Errorf("supervisor: znnd reported frontier height %d for %s but no block at height %d", frontier.Height, s.cfg.ExecutorAddress, height)
		}
	}
	if found == nil {
		return frontier, false, nil
	}
	r := *found
	if err := u.log.Sent(r); err != nil {
		u.logFailed(err)
		return frontier, true, nil
	}
	u.follow(r, nil)
	if p := u.pending[lane(r)]; p.slot >= 0 && lane(r) == laneBatch {
		// The worker may have retracted the batch since it was sent.
		st := s.slots[p.slot].st
		st.mu.Lock()
		held, ok := st.commitments[r.BatchID]
		if data, err := batchData(held); !ok || err != nil || types.NewHash(data) != r.DataHash {
			st.unresolved.retracted = true
		}
		st.mu.Unlock()
	}
	log.Printf("supervisor: domain %d %s: following send %s at account height %d again, which the node still pools", r.DomainID, sendLabel(r), r.Hash, r.Height)
	return frontier, true, nil
}

// frontierMoved reports, and logs, that b was not built on the account
// frontier f that followForgotten read: the node has another one now, or
// another node answered. It also reports a b whose receive was read
// before, which a node that is behind makes the submitter build again. The
// next pass builds again.
func (u *submitter) frontierMoved(f, b *nom.AccountBlock) bool {
	var height uint64
	var hash types.Hash
	if f != nil {
		height, hash = f.Height, f.Hash
	}
	switch {
	case b.Height != height+1:
		u.outage(fmt.Errorf("supervisor: account frontier of %s moved from height %d to %d while building", u.s.cfg.ExecutorAddress, height, b.Height-1))
	case b.PreviousHash != hash:
		u.outage(fmt.Errorf("supervisor: account block of %s at height %d changed from %s to %s while building", u.s.cfg.ExecutorAddress, height, hash, b.PreviousHash))
	case u.settled[b.Hash] != 0:
		u.outage(fmt.Errorf("supervisor: znnd reports account height %d for %s, below send %s, whose receive was read before", height, u.s.cfg.ExecutorAddress, b.Hash))
	default:
		return false
	}
	return true
}

// batchData returns the Data of a SubmitBatch send that carries c.
func batchData(c codec.BatchCommitment) ([]byte, error) {
	enc, err := c.Encode()
	if err != nil {
		return nil, err
	}
	return definition.ABISettlement.PackMethod(definition.SettlementSubmitBatchMethodName, enc)
}

// laneFrontier logs that a build at b's height lands at or below the
// other lane's unresolved send o, as a znnd node that has not seen o
// reports.
func (u *submitter) laneFrontier(b *nom.AccountBlock, o *pendingSend) {
	u.warnf("lane-frontier", "supervisor: WARN: submitter: znnd node at %s reports account height %d for %s, below the unresolved send at height %d; building again", redactEndpoint(u.s.cfg.ZnndEndpoint), b.Height-1, u.s.cfg.ExecutorAddress, o.r.Height)
}

// check follows p, a lane's unresolved send, one step.
func (u *submitter) check(p *pendingSend) {
	s := u.s
	var st *workerState
	if p.slot >= 0 {
		st = s.slots[p.slot].st
	}
	d := p.r.DomainID

	var ck sendCheck
	var err error
	if p.unreadable == nil {
		ck, err = resolveSend(s.src.Node, s.src.Anchors, s.cfg.ExecutorAddress, s.cfg.PillarName, p.r)
	} else {
		ck = sendCheck{Fault: fmt.Errorf("%w: domain %d %s: send %s in the submission log cannot be read by this build: %w; it is recorded abandoned and not followed", ErrInconsistent, d, sendLabel(p.r), p.r.Hash, p.unreadable)}
	}
	if err == nil && u.settle(p, ck) {
		u.again(p, st, ck)
		return
	}
	switch {
	case err != nil:
		u.outage(err)

	case st == nil && (ck.Outcome != "" || ck.Fault != nil):
		u.dropRemoved(p, ck)

	case ck.Fault != nil && ck.Outcome == "":
		u.halt(st, d, ck.Fault)
		u.abandon(p, st)

	case ck.Fault != nil:
		u.halt(st, d, ck.Fault)
		u.finish(p, st, ck.Outcome, ck.Other)

	case ck.Unconfirmed:
		if ck.Pooled != nil && u.reprice(p, ck.Pooled, ck.Frontier) {
			return
		}
		if ck.Age >= u.threshold() && !p.alerted {
			text := fmt.Sprintf("send %s for domain %d %s has not been received by Settlement after %d momenta (confirmationDepth x 10 is %d)", p.r.Hash, d, sendLabel(p.r), ck.Age, u.threshold())
			u.mu.Lock()
			u.alertText[lane(p.r)] = text
			u.mu.Unlock()
			p.alerted = true
			log.Printf("supervisor: WARN: %s", text)
		}

	case ck.Outcome != "":
		u.finish(p, st, ck.Outcome, ck.Other)
	}
}

// reprice replaces p's pooled send old with a copy that pays the fusion
// price after the frontier momentum m. It acts only once dynamic plasma
// is active at m, when old acknowledges a momentum below m and p was
// not checked at m's height yet. It records the copy before publishing
// it, as every send is, ends the other lane's send above old when the
// publish succeeds, and reports whether it replaced p's send.
func (u *submitter) reprice(p *pendingSend, old *nom.AccountBlock, m *nom.Momentum) bool {
	if m.Version < nom.DynamicPlasmaMomentumVersion || m.Height <= old.MomentumAcknowledged.Height || p.pricedAt == m.Height {
		return false
	}
	p.pricedAt = m.Height

	r := p.r
	d := r.DomainID
	label := sendLabel(r)
	b, err := repriceSend(u.s.src.Node, u.s.key, u.s.cfg.NetworkName, r, old, m)
	if err != nil {
		if errors.Is(err, errForeignSend) {
			// Nothing is signed; the next frontier momentum checks again.
			u.warnf("foreign-send", "supervisor: WARN: submitter: domain %d %s: not replacing send %s: %s", d, label, r.Hash, err.Error())
		} else if errors.Is(err, errInsufficientPlasma) {
			u.mu.Lock()
			u.plasmaText = err.Error()
			u.mu.Unlock()
			u.warnf("plasma", "supervisor: WARN: submitter: domain %d %s: replacing send %s: %s; retrying", d, label, old.Hash, err.Error())
		} else {
			u.outage(err)
		}
		return false
	}
	if b == nil {
		// What p's send pays suffices, so what holds it up may be below it.
		if u.pending[1-lane(r)] == nil {
			if _, _, err := u.followForgotten(); err != nil {
				u.outage(err)
			}
		}
		return false
	}

	r.Hash = b.Hash
	if err := u.log.Sent(r); err != nil {
		u.logFailed(err)
		return false
	}
	published := true
	if err := u.s.src.Node.PublishRawTransaction(b); err != nil {
		// The failed publish may still have reached the pool, so the
		// replacement is followed anyway.
		published = false
		log.Printf("supervisor: domain %d %s: publishing replacement %s failed: %q; following it", d, label, b.Hash, u.redactErr(err))
	} else {
		log.Printf("supervisor: domain %d %s: send %s at account height %d pays %d fused plasma, below the fusion price after momentum %d; replaced by %s paying %d", d, label, old.Hash, old.Height, old.FusedPlasma, m.Height, b.Hash, b.FusedPlasma)
	}

	p.r = r
	if p.alerted {
		p.alerted = false
		u.mu.Lock()
		u.alertText[lane(r)] = ""
		u.mu.Unlock()
	}
	u.mu.Lock()
	u.plasmaText = ""
	u.mu.Unlock()

	if q := u.pending[1-lane(r)]; published && q != nil && q.r.Height > old.Height && q.unreadable == nil {
		if q.slot < 0 {
			u.dropRemoved(q, sendCheck{Outcome: OutcomeDropped})
		} else {
			u.finish(q, u.s.slots[q.slot].st, OutcomeDropped, b.Hash)
		}
	}
	return true
}

// abandon closes the pending send of a domain that halted before the send's outcome was known.
func (u *submitter) abandon(p *pendingSend, st *workerState) {
	st.mu.Lock()
	st.unresolved = nil
	st.mu.Unlock()
	r := p.r
	r.Outcome = OutcomeAbandoned
	u.abandoned[r.Hash] = true
	if err := u.log.Resolved(r); err != nil {
		u.logFailed(err)
	}
	u.release(p)
	log.Printf("supervisor: domain %d %s: send %s abandoned: the domain halted", r.DomainID, sendLabel(r), r.Hash)
}

// dropRemoved records the outcome ck gives the pending send of a domain that is not configured,
// logs it and ends the send.
func (u *submitter) dropRemoved(p *pendingSend, ck sendCheck) {
	r := p.r
	r.Outcome = ck.Outcome
	if r.Outcome == "" {
		r.Outcome = OutcomeAbandoned
		u.abandoned[r.Hash] = true
	}
	if err := u.log.Resolved(r); err != nil {
		u.logFailed(err)
	}
	u.release(p)
	var fault string
	if ck.Fault != nil {
		fault = fmt.Sprintf(" (%v)", ck.Fault)
	}
	log.Printf("supervisor: WARN: submitter: domain %d is not configured: its send %s for %s from the submission log finished %s%s; nothing more is sent for it", r.DomainID, r.Hash, sendLabel(r), r.Outcome, fault)
}

// logFailed stops sending after a submission log write failed: the first call sets logText and
// logs one ERROR line; later calls do nothing.
func (u *submitter) logFailed(err error) {
	u.mu.Lock()
	if u.logText != "" {
		u.mu.Unlock()
		return
	}
	text := fmt.Sprintf("%v; nothing is sent until the executor restarts", err)
	u.logText = text
	u.mu.Unlock()
	log.Printf("supervisor: ERROR: submitter: %s", text)
}

// resume makes lg the submitter's log, raises each configured domain's
// mark to one above its batchId in accepted, and makes each lane's
// unresolved send in lg that lane's pending send; unreadable is why the
// laneBatch record cannot be read, or nil. Run calls it before any
// worker or the submitter starts.
func (u *submitter) resume(lg sendLog, accepted map[uint32]uint64, unreadable error) {
	u.mu.Lock()
	u.log = lg
	u.mu.Unlock()

	for _, sl := range u.s.slots {
		b, ok := accepted[sl.w.DomainID]
		if !ok {
			continue
		}
		sl.st.mu.Lock()
		mark := raiseNext(sl.st, b+1)
		sl.st.mu.Unlock()
		log.Printf("supervisor: domain %d: observed nextBatchId %d from the submission log", sl.w.DomainID, mark)
	}

	for _, r := range lg.Unresolved() {
		u.restore(r, unreadable)
	}
}

// restore makes r, a lane's unresolved record from the submission log,
// that lane's pending send. unreadable is why a laneBatch record cannot
// be read; a laneWithdrawal record is always readable.
func (u *submitter) restore(r SendRecord, unreadable error) {
	l := lane(r)
	if l != laneBatch {
		unreadable = nil
	}
	u.follow(r, unreadable)
	if unreadable != nil {
		return
	}
	if u.pending[l].slot >= 0 {
		log.Printf("supervisor: domain %d %s: following send %s at account height %d from the submission log", r.DomainID, sendLabel(r), r.Hash, r.Height)
	} else {
		next := "another batch"
		if l == laneWithdrawal {
			next = "another relay or release"
		}
		log.Printf("supervisor: WARN: submitter: domain %d is not configured; following its send %s for %s from the submission log to its outcome before sending %s", r.DomainID, r.Hash, sendLabel(r), next)
	}
}

// follow makes r its lane's pending send, for the slot of its domain or
// for none when the domain is not configured.
func (u *submitter) follow(r SendRecord, unreadable error) {
	l := lane(r)
	for i, sl := range u.s.slots {
		if sl.w.DomainID != r.DomainID {
			continue
		}
		if l == laneBatch {
			sl.st.mu.Lock()
			sl.st.unresolved = &unresolvedSend{batchID: r.BatchID}
			sl.st.mu.Unlock()
		}
		u.pending[l] = &pendingSend{slot: i, r: r, unreadable: unreadable}
		return
	}
	u.pending[l] = &pendingSend{slot: -1, r: r, unreadable: unreadable}
}

// release ends p, its lane's unresolved send, and clears its alert.
func (u *submitter) release(p *pendingSend) {
	if p.alerted {
		u.mu.Lock()
		u.alertText[lane(p.r)] = ""
		u.mu.Unlock()
	}
	u.pending[lane(p.r)] = nil
}

// backoff doubles the batch's delay, or starts it at the restart backoff's minimum, and returns
// the batch's retry state with its wait restarted.
func (u *submitter) backoff(d uint32, batchID uint64) *retryState {
	r := u.retry[d]
	if r != nil && r.batchID == batchID {
		r.delay = double(r.delay, u.s.policy)
	} else {
		r = &retryState{batchID: batchID, delay: u.s.policy.BackoffMin}
		u.retry[d] = r
	}
	r.until = u.now().Add(r.delay)
	r.plasma = false
	return r
}

// dropRetry forgets domain d's batch backoff and rejection count, and clears its rejection status.
func (u *submitter) dropRetry(st *workerState, d uint32) {
	delete(u.retry, d)
	st.mu.Lock()
	st.rejectError = ""
	st.mu.Unlock()
}

// settle notes the block whose receive gave ck its outcome, and p's own
// block, which can be a copy that another node still pools. It reports
// whether that receive had given its outcome before.
func (u *submitter) settle(p *pendingSend, ck sendCheck) (again bool) {
	if ck.Outcome == "" || ck.Received == (types.Hash{}) {
		return false
	}
	h := u.settled[ck.Received]
	u.settled[ck.Received], u.settled[p.r.Hash] = ck.ReceiveHeight, ck.ReceiveHeight
	return h != 0 && h == ck.ReceiveHeight
}

// again ends p, whose receive gave its outcome before: a node that is
// behind made the submitter follow the send again. Nothing is counted.
func (u *submitter) again(p *pendingSend, st *workerState, ck sendCheck) {
	r := p.r
	r.Outcome = ck.Outcome
	if st != nil && lane(r) == laneBatch {
		st.mu.Lock()
		st.unresolved = nil
		st.mu.Unlock()
	}
	if err := u.log.Resolved(r); err != nil {
		u.logFailed(err)
	}
	u.release(p)
	log.Printf("supervisor: domain %d %s: send %s finished %s before", r.DomainID, sendLabel(r), r.Hash, r.Outcome)
}

// finish closes the pending send with outcome o. other names the block
// that superseded it, or the replacement below it that dropped it.
func (u *submitter) finish(p *pendingSend, st *workerState, o Outcome, other types.Hash) {
	switch p.r.Method {
	case definition.SettlementRelayMessageMethodName:
		u.finishRelay(p, st, o, other)
		return
	case definition.SettlementReleaseWithdrawalsMethodName:
		u.finishRelease(p, o, other)
		return
	}
	r := p.r
	d, b := r.DomainID, r.BatchID

	// The worker's report of a batch it retracted after Settlement
	// accepted it is compared with the entry. It equals the entry when
	// the worker's re-cut saw every entry below it, and otherwise it is
	// a re-cut report, which the comparison drops and the worker
	// rebuilds.
	st.mu.Lock()
	retracted := st.unresolved != nil && st.unresolved.retracted
	st.unresolved = nil
	if o == OutcomeAccepted {
		if retracted {
			if held, ok := st.commitments[b]; ok {
				st.owed = &held
			} else {
				id := b
				st.recheck = &id
			}
		}
		raiseNext(st, b+1)
	}
	st.mu.Unlock()

	if retracted && o != OutcomeAccepted && o != OutcomeSupersededByMember {
		o = OutcomeSuperseded
		other = types.Hash{}
	}

	r.Outcome = o
	if err := u.log.Resolved(r); err != nil {
		u.logFailed(err)
	}
	u.release(p)

	switch o {
	case OutcomeAccepted:
		u.dropRetry(st, d)
		if retracted {
			log.Printf("supervisor: domain %d batch %d accepted (send %s) after its worker retracted it; the worker's report of the batch is compared with Settlement's entry", d, b, r.Hash)
		} else {
			log.Printf("supervisor: domain %d batch %d accepted (send %s)", d, b, r.Hash)
		}

	case OutcomeRejected:
		rs := u.backoff(d, b)
		rs.dropped = 0
		rs.rejections++
		log.Printf("supervisor: domain %d batch %d rejected by Settlement (send %s); retrying in %s", d, b, r.Hash, rs.delay)
		if rs.rejections >= rejectAlert {
			text := fmt.Sprintf("Settlement rejected batch %d %d consecutive times (latest send %s); retrying without limit, and each attempt costs plasma", b, rs.rejections, r.Hash)
			st.mu.Lock()
			st.rejectError = text
			st.mu.Unlock()
			if rs.rejections == rejectAlert {
				log.Printf("supervisor: domain %d ERROR: %s", d, text)
			} else {
				log.Printf("supervisor: domain %d WARN: %s", d, text)
			}
		}

	case OutcomeDropped:
		if other != (types.Hash{}) {
			log.Printf("supervisor: domain %d batch %d: send %s at account height %d was dropped by the replacement %s below it; rebuilding", d, b, r.Hash, r.Height, other)
			break
		}
		rs := u.backoff(d, b)
		rs.dropped = r.Height
		log.Printf("supervisor: domain %d batch %d: send %s at account height %d is unknown to the node; rebuilding in %s", d, b, r.Hash, r.Height, rs.delay)

	case OutcomeSupersededByMember:
		log.Printf("supervisor: domain %d batch %d: send %s superseded: Settlement accepted another member's batch %d", d, b, r.Hash, b)

	case OutcomeSuperseded:
		u.backoff(d, b).dropped = 0
		by := "retracted by the worker"
		if other != (types.Hash{}) {
			by = other.String()
		}
		log.Printf("supervisor: domain %d batch %d: send %s superseded (%s)", d, b, r.Hash, by)
	}
}
