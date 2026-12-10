package settlement

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"sync"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// AnchorSource reads each domain's recovery anchor from Settlement storage at the confirmed
// height, which is the frontier minus the confirmation depth.
type AnchorSource struct {
	r      *Reader
	depth  uint64
	prefix *finalizedPrefix // shared by copies of the source
	// members holds the members its Gates reads proved present since
	// the executor started; shared by copies of the source.
	members *knownMembers
}

// NewAnchorSource returns an anchor source over r.
func NewAnchorSource(r *Reader, confirmationDepth uint64) AnchorSource {
	return AnchorSource{r: r, depth: confirmationDepth, prefix: &finalizedPrefix{known: map[uint32]prefixMark{}}, members: &knownMembers{names: map[string]bool{}}}
}

// finalizedPrefix remembers, per domain, how many leading batches a
// Settled read found finalized and the height it read them at. Entries
// are never deleted or rewritten and finality never reverts as the
// height rises, so the count holds at that height and every later one.
type finalizedPrefix struct {
	mu    sync.Mutex
	known map[uint32]prefixMark
}

type prefixMark struct{ height, count uint64 }

// start returns the remembered count for domainID when it was read at
// or below height, and 0 otherwise.
func (p *finalizedPrefix) start(domainID uint32, height uint64) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	m, ok := p.known[domainID]
	if !ok || m.height > height {
		return 0
	}
	return m.count
}

// record stores (height, count) for domainID when count is above the
// remembered one.
func (p *finalizedPrefix) record(domainID uint32, height, count uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if m, ok := p.known[domainID]; ok && m.count >= count {
		return
	}
	p.known[domainID] = prefixMark{height: height, count: count}
}

// knownMembers holds the pillar name of every executor-set member a
// Gates read proved present since the executor started. Copies of an
// AnchorSource share it.
type knownMembers struct {
	mu    sync.Mutex
	names map[string]bool
}

// add records name.
func (k *knownMembers) add(name string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.names[name] = true
}

// list returns every recorded name, in no set order.
func (k *knownMembers) list() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make([]string, 0, len(k.names))
	for name := range k.names {
		out = append(out, name)
	}
	return out
}

// Settled is a domain's recovery anchor and Settlement's batch cursor, read in one view.
type Settled struct {
	Anchor      recovery.Anchor
	HaveAnchor  bool   // false at genesis
	NextBatchID uint64 // the cursor's NextBatchId
}

// Settled returns the domain's latest finalized batch anchor and its nextBatchId at the
// confirmed height.
func (a AnchorSource) Settled(domainID uint32) (Settled, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return Settled{}, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return Settled{}, err
	}
	start := a.prefix.start(domainID, h)
	s, known, err := settled(v, h, domainID, start)
	if err != nil {
		return Settled{}, err
	}
	a.prefix.record(domainID, h, known)
	return s, nil
}

// DomainAt is a domain's record read at the confirmed height.
type DomainAt struct {
	Height uint64                   // the confirmed height read
	Record *definition.DomainRecord // nil when the domain is not registered at Height
}

// Domain returns the domain's record at the confirmed height.
func (a AnchorSource) Domain(domainID uint32) (DomainAt, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return DomainAt{}, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return DomainAt{}, err
	}
	rec, ok, err := v.DomainRecord(domainID)
	if err != nil {
		return DomainAt{}, err
	}
	if !ok {
		return DomainAt{Height: h}, nil
	}
	return DomainAt{Height: h, Record: rec}, nil
}

// NextBatchID returns the domain's nextBatchId at the confirmed height, reading only the cursor.
func (a AnchorSource) NextBatchID(domainID uint32) (uint64, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return 0, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return 0, err
	}
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return 0, err
	}
	return cur.NextBatchId, nil
}

// AcceptedEntry returns the domain's stored entry for batchID at the confirmed height. A batchID
// not below that height's nextBatchId is a plain error; a missing entry below it is an error
// wrapping recovery.ErrHalted.
func (a AnchorSource) AcceptedEntry(domainID uint32, batchID uint64) (*definition.BatchEntry, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return nil, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return nil, err
	}
	return acceptedEntry(v, h, domainID, batchID)
}

// Accepted is a run of a domain's accepted entries and its nextBatchId, read in one view.
type Accepted struct {
	Height      uint64
	NextBatchID uint64
	Entries     []*definition.BatchEntry // consecutive batchIds from the one asked for, all below NextBatchID
}

// AcceptedEntries returns the domain's nextBatchId and at most max of its stored entries for
// consecutive batchIds from `from`, each below that nextBatchId, in one view at the confirmed
// height. The list is empty when from is at or above nextBatchId. A missing entry below
// nextBatchId is an error wrapping recovery.ErrHalted.
func (a AnchorSource) AcceptedEntries(domainID uint32, from uint64, max int) (Accepted, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return Accepted{}, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return Accepted{}, err
	}
	return acceptedEntries(v, h, domainID, from, max)
}

// Tip is what a domain's next batch must extend, read in one view at the confirmed height.
type Tip struct {
	Height      uint64                 // the confirmed height read
	NextBatchID uint64                 // the batchId the next accepted batch must carry
	Prev        *definition.BatchEntry // the entry at NextBatchID-1; nil when NextBatchID is 0
	FirstInput  uint64                 // GlobalInputIndex at ordinal ConsumedInputCount
	HaveInput   bool                   // false when that ordinal is absent
}

// Tip returns what the domain's next batch must extend, at the confirmed height.
func (a AnchorSource) Tip(domainID uint32) (Tip, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return Tip{}, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return Tip{}, err
	}
	return tip(v, h, domainID)
}

// Gates is what Settlement's submit checks read besides the batch and the cursor, read in one
// view at the confirmed height.
type Gates struct {
	Height        uint64                        // the confirmed height read
	GlobalPause   bool                          // PAUSE_SUBMIT is in force at Height in the global PauseState
	DomainPause   bool                          // PAUSE_SUBMIT is in force at Height in the domain's PauseState
	Member        *definition.ExecutorSetMember // pillarName's executor-set member; nil when it has none
	PillarActive  bool                          // pillarName is registered and not revoked
	Holder        string                        // pillar of the listed or known member, of any status, whose executor address is the executor's; "" when none
	Primary       string                        // pillar of primary(domainID, Height / FeeEpochMomentums); "" when no listed or known member is ACTIVE
	FallbackDelay uint64                        // the Periphery record's FallbackDelay; 0 when none is stored
	FallbackOpen  bool                          // Height is at least FallbackDelay past definition.BacklogSince; always false when Primary is pillarName
}

// Gates reads the submit pauses, pillarName's standing, the holder of
// executor's address and the domain's proposer turn, at the confirmed
// height. The member list is the node's frontier list plus every
// member a read of this source proved present since the executor
// started.
func (a AnchorSource) Gates(domainID uint32, pillarName string, executor types.Address) (Gates, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return Gates{}, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return Gates{}, err
	}
	names, err := a.r.c.ExecutorSetNames()
	if err != nil {
		return Gates{}, err
	}
	return a.gatesAt(v, h, domainID, pillarName, executor, names)
}

// memberRecorder is a gateReader whose ExecutorSetMember records each
// pillar name it proves present.
type memberRecorder struct {
	gateReader
	known *knownMembers
}

func (m memberRecorder) ExecutorSetMember(pillarName string) (*definition.ExecutorSetMember, bool, error) {
	member, ok, err := m.gateReader.ExecutorSetMember(pillarName)
	if err == nil && ok {
		m.known.add(pillarName)
	}
	return member, ok, err
}

// gatesAt runs gates over v with the node's listed names and every
// name an earlier read proved present, and records each name this
// read proves present. Each name is proved at height, so a known name
// adds only a member Settlement holds there.
func (a AnchorSource) gatesAt(v gateReader, height uint64, domainID uint32, pillarName string, executor types.Address, listed []string) (Gates, error) {
	return gates(memberRecorder{v, a.members}, height, domainID, pillarName, executor, append(append([]string{}, listed...), a.members.list()...))
}

// gateReader is the part of a View gates reads.
type gateReader interface {
	GlobalPauseState() (definition.PauseState, error)
	DomainPauseState(domainID uint32) (definition.PauseState, error)
	ExecutorSetMember(pillarName string) (*definition.ExecutorSetMember, bool, error)
	PillarActive(name string) (bool, error)
	DomainRecord(domainID uint32) (*definition.DomainRecord, bool, error)
	PeripheryConfig() (*definition.PeripheryConfig, bool, error)
}

// gates reads the global pause, the domain's pause, pillarName's member
// and pillar, then the member and pillar of every other listed name,
// the Periphery record and, when pillarName is not the primary, the
// domain record, all from v. names may repeat and need not hold
// pillarName. Read errors return unchanged.
func gates(v gateReader, height uint64, domainID uint32, pillarName string, executor types.Address, names []string) (Gates, error) {
	global, err := v.GlobalPauseState()
	if err != nil {
		return Gates{}, err
	}
	domain, err := v.DomainPauseState(domainID)
	if err != nil {
		return Gates{}, err
	}
	g := Gates{
		Height:      height,
		GlobalPause: global.InForce(definition.PauseScopeSubmit, height),
		DomainPause: domain.InForce(definition.PauseScopeSubmit, height),
	}
	m, ok, err := v.ExecutorSetMember(pillarName)
	if err != nil {
		return Gates{}, err
	}
	if ok {
		g.Member = m
	}
	g.PillarActive, err = v.PillarActive(pillarName)
	if err != nil {
		return Gates{}, err
	}

	seen := map[string]bool{}
	var sorted []string
	for _, name := range append(append([]string{}, names...), pillarName) {
		if !seen[name] {
			seen[name] = true
			sorted = append(sorted, name)
		}
	}
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(definition.ExecutorSetMemberKey(sorted[i]), definition.ExecutorSetMemberKey(sorted[j])) < 0
	})
	var set []*definition.ExecutorSetMember
	var activePillars []*definition.PillarInfo
	for _, name := range sorted {
		member, active := g.Member, g.PillarActive
		if name != pillarName {
			var ok bool
			member, ok, err = v.ExecutorSetMember(name)
			if err != nil {
				return Gates{}, err
			}
			if !ok {
				continue
			}
			active, err = v.PillarActive(name)
			if err != nil {
				return Gates{}, err
			}
		} else if member == nil {
			continue
		}
		set = append(set, member)
		if active {
			activePillars = append(activePillars, &definition.PillarInfo{Name: name})
		}
	}
	for _, member := range set {
		if member.ExecutorAddress == executor {
			g.Holder = member.PillarName
			break
		}
	}
	if p := proposerPrimary(set, activePillars, domainID, height/constants.FeeEpochMomentums); p != nil {
		g.Primary = p.PillarName
	}
	cfg, ok, err := v.PeripheryConfig()
	if err != nil {
		return Gates{}, err
	}
	if !ok {
		return g, nil
	}
	g.FallbackDelay = cfg.FallbackDelay
	if g.Primary == pillarName {
		return g, nil
	}
	rec, ok, err := v.DomainRecord(domainID)
	if err != nil {
		return Gates{}, err
	}
	if !ok {
		return g, nil
	}
	since := definition.BacklogSince(rec, &global, &domain, height)
	g.FallbackOpen = since != 0 && height >= since && height-since >= cfg.FallbackDelay
	return g, nil
}

// proposerPrimary returns primary(domainID, epoch) =
// eligible[(epoch + domainID) mod len(eligible)]. eligible is the ACTIVE
// members of set that are not timed-out at epoch, in set order, or every
// ACTIVE member when all of them are timed-out. It returns nil when no
// member is ACTIVE. set must be in storage-key order. It copies
// go-zenon's implementation.ProposerPrimary, which the executor cannot
// import because that package needs cgo; proposer_cgo_test.go checks
// that the two agree.
func proposerPrimary(set []*definition.ExecutorSetMember, activePillars []*definition.PillarInfo, domainID uint32, epoch uint64) *definition.ExecutorSetMember {
	var active, eligible []*definition.ExecutorSetMember
	for _, member := range set {
		if !isActiveMember(member, activePillars) {
			continue
		}
		active = append(active, member)
		if !member.IsTimedOut(epoch) {
			eligible = append(eligible, member)
		}
	}
	if len(eligible) == 0 {
		eligible = active
	}
	if len(eligible) == 0 {
		return nil
	}
	return eligible[(epoch+uint64(domainID))%uint64(len(eligible))]
}

// isActiveMember reports whether m's status is ExecutorStatusActive and
// its pillar is in activePillars.
func isActiveMember(m *definition.ExecutorSetMember, activePillars []*definition.PillarInfo) bool {
	if m.Status != definition.ExecutorStatusActive {
		return false
	}
	for _, pillar := range activePillars {
		if pillar.Name == m.PillarName {
			return true
		}
	}
	return false
}

// RelayQuery names the batch and the outbox ids a Relay read checks.
type RelayQuery struct {
	BatchID uint64
	IDs     []types.Hash // read in order, stopping at the first that is not processed
}

// RelayState is what a domain's relay and release sends check, read in
// one view at the confirmed height.
type RelayState struct {
	Height    uint64                 // the confirmed height read
	Paused    bool                   // PAUSE_RELAY is in force at Height in the global or the domain's PauseState
	PauseEnd  uint64                 // the later EndHeight(PauseScopeRelay) of the global and the domain's PauseState
	QueueLen  uint64                 // withdrawals waiting in the domain's release queue (Tail - Head)
	Entry     *definition.BatchEntry // the queried batch's entry; nil when the query is nil or its batch is not below nextBatchId
	Processed int                    // how many of the queried IDs, from the first, are processed, whatever Entry is; 0 when the query is nil
}

// Relay reads what the domain's relay and release sends check, at the
// confirmed height. q may be nil.
func (a AnchorSource) Relay(domainID uint32, q *RelayQuery) (RelayState, error) {
	h, err := a.r.ConfirmedHeight(a.depth)
	if err != nil {
		return RelayState{}, err
	}
	v, err := a.r.At(h)
	if err != nil {
		return RelayState{}, err
	}
	return relay(v, h, domainID, q)
}

// relayReader is the part of a View relay reads.
type relayReader interface {
	batchReader
	GlobalPauseState() (definition.PauseState, error)
	DomainPauseState(domainID uint32) (definition.PauseState, error)
	ReleaseQueueMeta(domainID uint32) (*definition.ReleaseQueueMeta, error)
	OutboxProcessed(outboxID types.Hash) (bool, error)
}

// relay reads the global pause, the domain's pause and the release
// queue
// cursors, then with a query the cursor, the batch's entry when it is
// below nextBatchId, and the processed flags up to the first that is
// not set, all from v. A missing entry below nextBatchId and a queue
// head above its tail are errors wrapping recovery.ErrHalted. Read
// errors return unchanged.
func relay(v relayReader, height uint64, domainID uint32, q *RelayQuery) (RelayState, error) {
	global, err := v.GlobalPauseState()
	if err != nil {
		return RelayState{}, err
	}
	domain, err := v.DomainPauseState(domainID)
	if err != nil {
		return RelayState{}, err
	}
	meta, err := v.ReleaseQueueMeta(domainID)
	if err != nil {
		return RelayState{}, err
	}
	if meta.Tail < meta.Head {
		return RelayState{}, halted(height, "domain %d release queue head %d is above its tail %d", domainID, meta.Head, meta.Tail)
	}
	rs := RelayState{
		Height:   height,
		Paused:   global.InForce(definition.PauseScopeRelay, height) || domain.InForce(definition.PauseScopeRelay, height),
		PauseEnd: max(global.EndHeight(definition.PauseScopeRelay), domain.EndHeight(definition.PauseScopeRelay)),
		QueueLen: meta.Tail - meta.Head,
	}
	if q == nil {
		return rs, nil
	}

	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return RelayState{}, err
	}
	if q.BatchID < cur.NextBatchId {
		e, ok, err := v.BatchEntry(domainID, q.BatchID)
		if err != nil {
			return RelayState{}, err
		}
		if !ok {
			return RelayState{}, halted(height, "domain %d batch %d is below nextBatchId %d but has no entry", domainID, q.BatchID, cur.NextBatchId)
		}
		rs.Entry = e
	}
	// The outcome of a relay needs the flags even when a reorg has removed
	// the batch, so they are read whether or not the entry was.
	for _, id := range q.IDs {
		done, err := v.OutboxProcessed(id)
		if err != nil {
			return RelayState{}, err
		}
		if !done {
			break
		}
		rs.Processed++
	}
	return rs, nil
}

// batchReader is the part of a View settled, acceptedEntry and tip read.
type batchReader interface {
	InputSequenceCursor(domainID uint32) (*definition.InputSequenceCursor, error)
	BatchEntry(domainID uint32, batchID uint64) (*definition.BatchEntry, bool, error)
	DomainInputOrdinal(domainID uint32, ordinal uint64) (*definition.DomainInputOrdinal, bool, error)
}

// tip reads the cursor, then the entry below its nextBatchId, then the domain's next unconsumed
// input, all from v. A missing entry below nextBatchId is an error wrapping recovery.ErrHalted.
func tip(v batchReader, height uint64, domainID uint32) (Tip, error) {
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return Tip{}, err
	}
	t := Tip{Height: height, NextBatchID: cur.NextBatchId}
	if cur.NextBatchId > 0 {
		e, ok, err := v.BatchEntry(domainID, cur.NextBatchId-1)
		if err != nil {
			return Tip{}, err
		}
		if !ok {
			return Tip{}, halted(height, "domain %d batch %d is below nextBatchId %d but has no entry", domainID, cur.NextBatchId-1, cur.NextBatchId)
		}
		t.Prev = e
	}
	o, ok, err := v.DomainInputOrdinal(domainID, cur.ConsumedInputCount)
	if err != nil {
		return Tip{}, err
	}
	if ok {
		t.FirstInput = o.GlobalInputIndex
		t.HaveInput = true
	}
	return t, nil
}

// settled returns the last of the domain's batches finalized at height
// such that every batch below it is finalized too, with the cursor's
// nextBatchId and known, the number of leading batches finalized at
// height. start is a count of leading batches the caller already knows
// are finalized at height, 0 when it knows none.
//
// The walk runs forward from start and stops at the first batch not
// finalized. When start is 0 and height is at least
// WithdrawalDelayMax, it first finds a floor: walking down from
// nextBatchId-1, the first entry with SubmittedAtHeight +
// WithdrawalDelayMax <= height is finalized, and so is every batch
// below it, because no withdrawal delay exceeds WithdrawalDelayMax and
// acceptance heights never decrease in batchId order. So a walk reads
// at most the batches accepted in the last WithdrawalDelayMax heights,
// plus one, whatever nextBatchId is.
func settled(v batchReader, height uint64, domainID uint32, start uint64) (s Settled, known uint64, err error) {
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return Settled{}, 0, err
	}
	if cur.NextBatchId == 0 {
		return Settled{}, 0, nil
	}
	if start > cur.NextBatchId {
		start = 0
	}

	entry := func(b uint64) (*definition.BatchEntry, error) {
		e, ok, err := v.BatchEntry(domainID, b)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, halted(height, "domain %d batch %d is below nextBatchId %d but has no entry", domainID, b, cur.NextBatchId)
		}
		return e, nil
	}

	var last *definition.BatchEntry
	if start > 0 {
		e, err := entry(start - 1)
		if err != nil {
			return Settled{}, 0, err
		}
		if e.IsFinalized(height) {
			last = e
		} else {
			start = 0
		}
	}
	if start == 0 && height >= constants.WithdrawalDelayMax {
		for b := cur.NextBatchId; b > 0; b-- {
			e, err := entry(b - 1)
			if err != nil {
				return Settled{}, 0, err
			}
			if e.SubmittedAtHeight <= height-constants.WithdrawalDelayMax {
				start, last = b, e
				break
			}
		}
	}

	known = start
	for b := start; b < cur.NextBatchId; b++ {
		e, err := entry(b)
		if err != nil {
			return Settled{}, 0, err
		}
		if !e.IsFinalized(height) {
			break
		}
		last = e
		known = b + 1
	}

	if last == nil {
		return Settled{NextBatchID: cur.NextBatchId}, 0, nil
	}
	return Settled{
		Anchor:      recovery.Anchor{PostStateRoot: last.PostStateRoot, LastInputSeq: last.LastInputSeq},
		HaveAnchor:  true,
		NextBatchID: cur.NextBatchId,
	}, known, nil
}

// acceptedEntry reads the cursor and the entry for batchID from one view.
//
// A batchID not below the cursor is a plain error rather than a halt: the view's frontier can
// sit below the one an earlier cursor read came from (a reorg in progress, or a load-balanced
// node), so the batch may not be visible yet.
func acceptedEntry(v batchReader, height uint64, domainID uint32, batchID uint64) (*definition.BatchEntry, error) {
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return nil, err
	}
	if batchID >= cur.NextBatchId {
		return nil, fmt.Errorf("settlement: domain %d batch %d is not below nextBatchId %d at height %d", domainID, batchID, cur.NextBatchId, height)
	}
	e, ok, err := v.BatchEntry(domainID, batchID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, halted(height, "domain %d batch %d is below nextBatchId %d but has no entry", domainID, batchID, cur.NextBatchId)
	}
	return e, nil
}

// acceptedEntries reads the cursor, then up to max entries from `from` below it, from one view.
func acceptedEntries(v batchReader, height uint64, domainID uint32, from uint64, max int) (Accepted, error) {
	cur, err := v.InputSequenceCursor(domainID)
	if err != nil {
		return Accepted{}, err
	}
	out := Accepted{Height: height, NextBatchID: cur.NextBatchId}
	for b := from; b < cur.NextBatchId && len(out.Entries) < max; b++ {
		e, ok, err := v.BatchEntry(domainID, b)
		if err != nil {
			return Accepted{}, err
		}
		if !ok {
			return Accepted{}, halted(height, "domain %d batch %d is below nextBatchId %d but has no entry", domainID, b, cur.NextBatchId)
		}
		out.Entries = append(out.Entries, e)
	}
	return out, nil
}

// EntryMatches returns nil when e equals c on the protocol version, the input range, the four
// roots, the data-availability hash and mode, the asset flow summary, the fee total and the proof data, else an
// error naming the first differing field. It ignores the fields Settlement assigns on
// acceptance. The error is not wrapped in recovery.ErrHalted.
func EntryMatches(e *definition.BatchEntry, c codec.BatchCommitment) error {
	if e.ProtocolVersion != c.Versions.ProtocolVersion {
		return fmt.Errorf("protocolVersion %d, want %d", e.ProtocolVersion, c.Versions.ProtocolVersion)
	}
	if e.FirstInputSeq != c.FirstInputSeq {
		return fmt.Errorf("firstInputSeq %d, want %d", e.FirstInputSeq, c.FirstInputSeq)
	}
	if e.LastInputSeq != c.LastInputSeq {
		return fmt.Errorf("lastInputSeq %d, want %d", e.LastInputSeq, c.LastInputSeq)
	}
	roots := []struct {
		name      string
		got, want types.Hash
	}{
		{"preStateRoot", e.PreStateRoot, c.PreStateRoot},
		{"postStateRoot", e.PostStateRoot, c.PostStateRoot},
		{"receiptRoot", e.ReceiptRoot, c.ReceiptRoot},
		{"outboxRoot", e.OutboxRoot, c.OutboxRoot},
		{"daHash", e.DaHash, c.DAHash},
	}
	for _, r := range roots {
		if r.got != r.want {
			return fmt.Errorf("%s %s, want %s", r.name, r.got, r.want)
		}
	}
	if e.DaMode != c.DAMode {
		return fmt.Errorf("daMode %d, want %d", e.DaMode, c.DAMode)
	}
	flow, err := c.AssetFlowSummary.Encode()
	if err != nil {
		return fmt.Errorf("assetFlowSummary: %w", err)
	}
	if !bytes.Equal(e.AssetFlowSummary, flow) {
		return errors.New("assetFlowSummary differs")
	}
	fee := e.FeeTotal
	if fee == nil {
		fee = new(big.Int)
	}
	if want := new(big.Int).SetBytes(c.FeeTotal[:]); fee.Cmp(want) != 0 {
		return fmt.Errorf("feeTotal %s, want %s", fee, want)
	}
	if !bytes.Equal(e.ProofData, c.ProofData) {
		return errors.New("proofData differs")
	}
	return nil
}
