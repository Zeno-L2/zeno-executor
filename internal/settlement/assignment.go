package settlement

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// Assignment implements ledger.AssignmentSource.
//
// A momentum whose hash-checked content lists no Settlement block has an empty assignment and
// needs no proof. Otherwise the supervisor proves the domain's received-input counter at the
// momentum only and serves ordinals nextOrdinal .. count-1. Three halts pin nextOrdinal to the
// counter before the momentum, because only the supervisor holds the momentum's proven state:
// the counter below nextOrdinal, a served ordinal whose send Settlement did not receive in this
// momentum, and ordinal nextOrdinal-1 received in this momentum. An absent ordinal
// nextOrdinal-1 passes: Settlement deletes an input's record when it accepts the batch that
// consumes it. So the halts do not pin nextOrdinal when ordinal nextOrdinal-1 was admitted and
// consumed in this momentum: a worker ahead by such ordinals passes when every served ordinal
// is present or none is served. An absent ordinal at or above nextOrdinal was admitted and
// consumed in this momentum, by a batch accepted after its receive; the cursor must show it
// consumed, and its send and global index come from the momentum's successful Settlement
// receives (admittedAt), checked against every record still present. Every entry carries its
// record's inputChainValue_after; a consumed entry carries none, except the momentum's last,
// which carries the domain's inputChainHead. A ChunkedInputFinalize entry also names the Start
// and chunk sends of the attempt it consumed, chosen by the chunk hashes Settlement stored
// (chunkedSources).
func (r *Reader) Assignment(domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	ms, err := r.c.DetailedMomentumsByHeight(height, 1)
	if err != nil {
		return nil, err
	}
	m, ran, received, receives, err := settlementReceives(ms, height, hash)
	if err != nil {
		return nil, err
	}
	if !ran {
		return nil, nil
	}
	// Build the view from this momentum: a second fetch could return a different momentum.
	v := &View{Height: height, c: r.c, root: m.StateRoot, time: m.TimestampUnix}

	// The node answers getProof from its current chain, so a reorg at height after the fetch
	// above surfaces as a halt from a proof read. The halt stands only when the momentum still
	// hashes to hash.
	guard := func(err error) error {
		if err != nil && errors.Is(err, recovery.ErrHalted) {
			if uerr := r.unchanged(height, hash); uerr != nil {
				return uerr
			}
		}
		return err
	}

	count, err := v.DomainInputCounter(domainID)
	if err != nil {
		return nil, guard(err)
	}
	if count < nextOrdinal {
		return nil, halted(height, "domain %d received-input count %d is below the worker's next ordinal %d", domainID, count, nextOrdinal)
	}
	var entries []ledger.AssignmentEntry
	var absent []bool
	anyAbsent := false
	for o := nextOrdinal; o < count; o++ {
		e, ok, err := v.DomainInputOrdinal(domainID, o)
		if err != nil {
			return nil, guard(err)
		}
		if !ok {
			anyAbsent = true
			absent = append(absent, true)
			entries = append(entries, ledger.AssignmentEntry{Ordinal: o})
			continue
		}
		absent = append(absent, false)
		if !received[e.SourceAccountBlockHash] {
			return nil, halted(height, "domain %d ordinal %d was not admitted at this momentum: the worker's next ordinal %d is behind Settlement", domainID, o, nextOrdinal)
		}
		entries = append(entries, ledger.AssignmentEntry{
			Ordinal:                o,
			GlobalInputIndex:       e.GlobalInputIndex,
			SourceAccountBlockHash: e.SourceAccountBlockHash,
			InputChainValueAfter:   e.InputChainValueAfter,
		})
	}
	if nextOrdinal > 0 {
		p, ok, err := v.DomainInputOrdinal(domainID, nextOrdinal-1)
		if err != nil {
			return nil, guard(err)
		}
		if ok && received[p.SourceAccountBlockHash] {
			return nil, halted(height, "domain %d ordinal %d was admitted at this momentum: the worker's next ordinal %d is ahead of Settlement", domainID, nextOrdinal-1, nextOrdinal)
		}
	}
	if anyAbsent {
		cur, err := v.InputSequenceCursor(domainID)
		if err != nil {
			return nil, guard(err)
		}
		for i, e := range entries {
			if absent[i] && e.Ordinal >= cur.ConsumedInputCount {
				return nil, halted(height, "domain %d ordinal %d is absent below the received-input count %d: the worker's next ordinal %d is behind Settlement", domainID, e.Ordinal, count, nextOrdinal)
			}
		}
		adm, err := r.admittedAt(v, height, domainID, receives, guard)
		if err != nil {
			return nil, err
		}
		if uint64(len(adm)) != count-nextOrdinal {
			return nil, halted(height, "domain %d has %d inputs admitted at this momentum, not the %d its received-input count adds", domainID, len(adm), count-nextOrdinal)
		}
		for i := range entries {
			e := &entries[i]
			if !absent[i] && (e.SourceAccountBlockHash != adm[i].send || e.GlobalInputIndex != adm[i].global) {
				return nil, halted(height, "domain %d ordinal %d is send %s at global index %d, but Settlement's receives at this momentum give send %s at %d", domainID, e.Ordinal, e.SourceAccountBlockHash, e.GlobalInputIndex, adm[i].send, adm[i].global)
			}
			e.SourceAccountBlockHash = adm[i].send
			e.GlobalInputIndex = adm[i].global
		}
		if last := &entries[len(entries)-1]; last.InputChainValueAfter == (types.Hash{}) {
			head, err := v.InputChainHead(domainID)
			if err != nil {
				return nil, guard(err)
			}
			last.InputChainValueAfter = head
		}
	}
	if len(entries) == 0 {
		return nil, nil
	}

	if err := oneInputPerSend(height, domainID, entries); err != nil {
		return nil, err
	}

	for i := range entries {
		e := &entries[i]
		sh, ok, err := r.c.ConfirmationHeight(e.SourceAccountBlockHash)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("settlement: node has no confirmed send %s for domain %d ordinal %d", e.SourceAccountBlockHash, domainID, e.Ordinal)
		}
		if sh == 0 || sh > height {
			return nil, fmt.Errorf("settlement: node confirms send %s at height %d, outside [1, %d]", e.SourceAccountBlockHash, sh, height)
		}
		e.SendMomentumHeight = sh
	}

	succeeded := make(map[types.Hash]bool, len(receives))
	for _, rb := range receives {
		if bytes.Equal(rb.Data, receiveSuccess) {
			succeeded[rb.FromBlockHash] = true
		}
	}
	sendMomenta := make(map[uint64]*nom.DetailedMomentum)
	detailed := func(h uint64) (*nom.DetailedMomentum, error) {
		if dm, ok := sendMomenta[h]; ok {
			return dm, nil
		}
		sms, err := r.c.DetailedMomentumsByHeight(h, 1)
		if err != nil {
			return nil, err
		}
		if _, err := checkedMomentum(sms, h); err != nil {
			return nil, err
		}
		sendMomenta[h] = sms[0]
		return sms[0], nil
	}
	momentum := func(h uint64) (*nom.Momentum, error) {
		dm, err := detailed(h)
		if err != nil {
			return nil, err
		}
		return dm.Momentum, nil
	}
	var deps *chunkedDeps
	for i := range entries {
		e := &entries[i]
		dm, err := detailed(e.SendMomentumHeight)
		if err != nil {
			return nil, err
		}
		listed := false
		for _, h := range dm.Momentum.Content {
			if h.Hash == e.SourceAccountBlockHash {
				listed = true
				break
			}
		}
		if !listed {
			return nil, fmt.Errorf("settlement: node's momentum at height %d does not list send %s for domain %d ordinal %d", e.SendMomentumHeight, e.SourceAccountBlockHash, domainID, e.Ordinal)
		}
		send, err := sendBlockIn(dm, e.SourceAccountBlockHash)
		if err != nil {
			return nil, err
		}
		if payloadHash, ok := chunkedFinalize(send, domainID); ok {
			if deps == nil {
				d := r.chunkedDeps(m, momentum)
				deps = &d
			}
			if e.Chunked, err = chunkedSources(height, send, domainID, payloadHash, received, succeeded, *deps); err != nil {
				return nil, err
			}
		}
	}

	if err := r.unchanged(height, hash); err != nil {
		return nil, err
	}
	return entries, nil
}

// oneInputPerSend halts when two entries share a source send. With the per-entry check that
// each ordinal's send was received in this momentum, every input then maps to its own Settlement
// receive block, so a momentum carries at most as many domain inputs as Settlement receives.
func oneInputPerSend(height uint64, domainID uint32, entries []ledger.AssignmentEntry) error {
	seen := make(map[types.Hash]uint64, len(entries))
	for _, e := range entries {
		if first, dup := seen[e.SourceAccountBlockHash]; dup {
			return halted(height, "domain %d ordinals %d and %d share send %s", domainID, first, e.Ordinal, e.SourceAccountBlockHash)
		}
		seen[e.SourceAccountBlockHash] = e.Ordinal
	}
	return nil
}

// receiveSuccess is the Data of a Settlement contract-receive block
// whose method executed: go-zenon's resultSuccess (vm/vm.go), a
// big-endian u64. A failed receive carries resultFail, 2.
var receiveSuccess = []byte{0, 0, 0, 0, 0, 0, 0, 1}

// admittingMethods are the Settlement methods whose successful receive
// admits exactly one input.
var admittingMethods = map[string]bool{
	definition.SettlementCallL2MethodName:               true,
	definition.SettlementDepositMethodName:              true,
	definition.SettlementBuyStorageMethodName:           true,
	definition.SettlementChunkedInputFinalizeMethodName: true,
}

// admitted is one input Settlement admitted for a domain at a momentum.
type admitted struct {
	send   types.Hash
	global uint64
}

// settlementReceipt is one Settlement contract-receive block of a
// momentum, in execution order: its Data (the execution status), its
// send's hash and the send's Data. sendData is nil for a failed
// receive, whose send is not fetched.
type settlementReceipt struct {
	status   []byte
	send     types.Hash
	sendData []byte
}

// admittedPositions returns the inputs Settlement admitted for domainID
// among receipts, in admission order: every successful receive of an
// admitting method naming domainID. A global index is the receive's
// position among all successful admitting-method receives in receipts,
// whatever their domain, added to counter minus their number. counter
// is the global received-input counter after the momentum, and before
// is the counter at the previous momentum: the number of admitting
// receives must equal the counter's change across the momentum.
func admittedPositions(height uint64, domainID uint32, receipts []settlementReceipt, counter, before uint64) ([]admitted, error) {
	var out []admitted
	var total uint64
	for _, rc := range receipts {
		if !bytes.Equal(rc.status, receiveSuccess) {
			continue
		}
		m, err := definition.ABISettlement.MethodById(rc.sendData)
		if err != nil || !admittingMethods[m.Name] {
			continue
		}
		position := total
		total++
		var p struct{ DomainId uint32 }
		if err := definition.ABISettlement.UnpackMethod(&p, m.Name, rc.sendData); err != nil {
			return nil, halted(height, "Settlement admitted send %s whose %s arguments do not decode", rc.send, m.Name)
		}
		if p.DomainId == domainID {
			out = append(out, admitted{send: rc.send, global: position})
		}
	}
	if counter < total {
		return nil, halted(height, "the global received-input counter %d is below the %d inputs Settlement admitted at this momentum", counter, total)
	}
	if counter < before || counter-before != total {
		return nil, halted(height, "the global received-input counter moved from %d to %d across this momentum, but Settlement admitted %d inputs in it", before, counter, total)
	}
	for i := range out {
		out[i].global += counter - total
	}
	return out, nil
}

// admittedAt fetches the send of every successful receive in receives,
// reads the global counter at v and at the previous momentum and
// returns admittedPositions over them. guard wraps each proven read as Assignment's does.
func (r *Reader) admittedAt(v *View, height uint64, domainID uint32, receives []*nom.AccountBlock, guard func(error) error) ([]admitted, error) {
	receipts := make([]settlementReceipt, 0, len(receives))
	for _, rb := range receives {
		rc := settlementReceipt{status: rb.Data, send: rb.FromBlockHash}
		if bytes.Equal(rb.Data, receiveSuccess) {
			st, err := r.c.SendStatus(rb.FromBlockHash)
			if err != nil {
				return nil, err
			}
			if st.Block == nil {
				return nil, fmt.Errorf("settlement: node has no confirmed send %s that Settlement received at height %d", rb.FromBlockHash, height)
			}
			for _, d := range st.Block.DescendantBlocks {
				if d == nil {
					return nil, fmt.Errorf("settlement: node returned a block for send %s that does not hash to it", rb.FromBlockHash)
				}
			}
			if st.Block.ComputeHash() != rb.FromBlockHash {
				return nil, fmt.Errorf("settlement: node returned a block for send %s that does not hash to it", rb.FromBlockHash)
			}
			rc.sendData = st.Block.Data
		}
		receipts = append(receipts, rc)
	}
	counter, err := v.ReceivedInputCounter()
	if err != nil {
		return nil, guard(err)
	}
	prev, err := r.At(height - 1)
	if err != nil {
		return nil, err
	}
	before, err := prev.ReceivedInputCounter()
	if err != nil {
		return nil, guard(err)
	}
	return admittedPositions(height, domainID, receipts, counter, before)
}

// unchanged re-fetches the momentum at height and returns a plain error unless it passes
// checkedMomentum and hashes to hash.
func (r *Reader) unchanged(height uint64, hash types.Hash) error {
	ms, err := r.c.DetailedMomentumsByHeight(height, 1)
	if err != nil {
		return err
	}
	m, err := checkedMomentum(ms, height)
	if err != nil {
		return err
	}
	if m.Hash != hash {
		return fmt.Errorf("settlement: node's momentum at height %d changed during the read", height)
	}
	return nil
}

// checkedMomentum returns the node's momentum at height after checking that it is that
// height, has no nil content entry, and hashes to its own Hash.
func checkedMomentum(ms []*nom.DetailedMomentum, height uint64) (*nom.Momentum, error) {
	if len(ms) == 0 || ms[0] == nil || ms[0].Momentum == nil || ms[0].Momentum.Height != height {
		return nil, fmt.Errorf("settlement: node returned no momentum at height %d", height)
	}
	m := ms[0].Momentum
	// Hashing a nil content entry can panic, so this runs before ComputeHash.
	for _, h := range m.Content {
		if h == nil {
			return nil, fmt.Errorf("settlement: momentum at height %d has a nil content entry", height)
		}
	}
	if m.ComputeHash() != m.Hash {
		return nil, fmt.Errorf("settlement: momentum at height %d does not hash to %s", height, m.Hash)
	}
	return m, nil
}

// settlementReceives checks the node's answer for the momentum at (height, hash). ran reports
// whether its content lists a SettlementContract block. received holds the FromBlockHash of
// every hash-checked Settlement contract-receive block in it, and receives holds those receive
// blocks in ascending Height, which is the order Settlement executed them in.
func settlementReceives(ms []*nom.DetailedMomentum, height uint64, hash types.Hash) (m *nom.Momentum, ran bool, received map[types.Hash]bool, receives []*nom.AccountBlock, err error) {
	m, err = checkedMomentum(ms, height)
	if err != nil {
		return nil, false, nil, nil, err
	}
	if m.Hash != hash {
		return nil, false, nil, nil, fmt.Errorf("settlement: node's momentum at height %d is %s, not %s", height, m.Hash, hash)
	}
	var headers []*types.AccountHeader
	for _, h := range m.Content {
		if h.Address == types.SettlementContract {
			headers = append(headers, h)
		}
	}
	if len(headers) == 0 {
		return m, false, nil, nil, nil
	}
	if m.Version < nom.StateRootMomentumVersion {
		return nil, false, nil, nil, halted(height, "momentum version %d predates StateRootSpork but holds %d Settlement account blocks: StateRootSpork must be active before OffchainExecutionSpork", m.Version, len(headers))
	}
	received = make(map[types.Hash]bool)
	for _, h := range headers {
		var b *nom.AccountBlock
		for _, c := range ms[0].AccountBlocks {
			if c != nil && c.Header() == *h {
				b = c
				break
			}
		}
		if b == nil {
			return nil, false, nil, nil, fmt.Errorf("settlement: momentum at height %d lists Settlement block %s that the node did not return", height, h.Hash)
		}
		// DescendantBlocksHash dereferences each entry, so nil entries are rejected first.
		for _, d := range b.DescendantBlocks {
			if d == nil {
				return nil, false, nil, nil, fmt.Errorf("settlement: Settlement block %s at height %d has a nil descendant", h.Hash, height)
			}
		}
		if b.ComputeHash() != b.Hash {
			return nil, false, nil, nil, fmt.Errorf("settlement: Settlement block %s at height %d does not hash to its hash", h.Hash, height)
		}
		if b.BlockType == nom.BlockTypeContractReceive {
			received[b.FromBlockHash] = true
			receives = append(receives, b)
		}
	}
	sort.Slice(receives, func(i, j int) bool { return receives[i].Height < receives[j].Height })
	return m, true, received, receives, nil
}
