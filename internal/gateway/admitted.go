package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/settlement"
)

// errNotAdmitted marks a batch whose records are not, in order, the
// inputs Settlement admitted for the domain from the batch's first
// ordinal: a record names a send Settlement refused or never admitted
// for the domain, repeats or reorders inputs, or leaves one out. It
// rests only on proven Settlement state, so it is permanent.
var errNotAdmitted = errors.New("the batch's inputs are not the ones Settlement admitted for the domain, in order")

// errOrdinalAbsent marks an ordinal a batch record needs that
// Settlement holds no record of at the height read.
var errOrdinalAbsent = errors.New("no Settlement record holds that ordinal")

// admittedInput is one of Settlement's per-input records: the input's
// global index and the hash of its send.
type admittedInput struct {
	gidx uint64
	send types.Hash
}

// admittedRun is a run of the domain's per-input records, from ordinal
// start on, that the engine proved. Settlement writes a record once,
// at admission, and only deletes it, so a record proven at one height
// is the same at every height that holds it.
type admittedRun struct {
	start  uint64
	inputs []admittedInput
}

// tailKey names one tail read: the momentum (r, hashR) that accepted
// batch id, and hashB, the hash of the momentum below it that the
// domain's ordinals were proven at.
type tailKey struct {
	r            uint64
	hashR, hashB types.Hash
	id           uint64
}

// admittedTail is the inputs Settlement admitted for the domain in the
// momentum key names before it accepted batch key.id, with the
// domain's input counter at key.r-1, so a later poll that checks the
// same batch does not read that momentum's receives again. ok is set
// once it holds them.
type admittedTail struct {
	key    tailKey
	count  uint64
	inputs []settlement.AdmittedInput
	ok     bool
}

// tailRead is one Settlement.AdmittedBefore call for key. Its goroutine
// sets inputs and err and then closes done. A poll that gives up
// waiting leaves it running, and the next poll for the same key waits
// on it instead of starting another.
type tailRead struct {
	key    tailKey
	done   chan struct{}
	inputs []settlement.AdmittedInput
	err    error
}

// tailInputs returns the inputs Settlement admitted before the
// accepting receive in key's momentum. It starts a read unless one for
// key is running or finished and unconsumed, and waits for it until
// the poll's context ends or the read timeout passes.
func (c *Chain) tailInputs(p *poll, key tailKey) ([]settlement.AdmittedInput, error) {
	run := c.tailRun
	if run == nil || run.key != key {
		run = &tailRead{key: key, done: make(chan struct{})}
		c.tailRun = run
		dom, s := c.cfg.DomainID, c.cfg.Settlement
		go func() {
			defer close(run.done)
			defer func() {
				if rv := recover(); rv != nil {
					run.err = fmt.Errorf("the read panicked: %v (at %s)", rv, panicSite())
				}
			}()
			run.inputs, run.err = s.AdmittedBefore(dom, key.r, key.hashR, key.hashB, key.id)
		}()
	}
	ctx, cancel := context.WithTimeout(p.ctx, c.readTimeout)
	defer cancel()
	select {
	case <-run.done:
		c.tailRun = nil
		return run.inputs, run.err
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: %w", errNoAnswer, ctx.Err())
	}
}

// ordinalReader returns the domain's per-input record at an ordinal,
// or false when the state it reads holds none.
type ordinalReader func(ordinal uint64) (admittedInput, bool, error)

// viewOrdinals reads the domain's per-input records proven in v.
func viewOrdinals(v SettlementView, domainID uint32) ordinalReader {
	return func(o uint64) (admittedInput, bool, error) {
		rec, ok, err := v.DomainInputOrdinal(domainID, o)
		if err != nil || !ok {
			return admittedInput{}, false, err
		}
		return admittedInput{rec.GlobalInputIndex, rec.SourceAccountBlockHash}, true, nil
	}
}

// viewAt returns Settlement storage at height h, with every read
// bounded by the poll's context and the engine's read timeout.
func (c *Chain) viewAt(p *poll, h uint64) (SettlementView, error) {
	v, err := withDeadline(p.ctx, c.readTimeout, func() (SettlementView, error) {
		return c.cfg.Settlement.At(h)
	})
	if err != nil {
		return nil, err
	}
	return timedView{ctx: p.ctx, timeout: c.readTimeout, view: v}, nil
}

// acceptedInputs returns the ordinal of accepted batch id's first input
// and a reader of the domain's per-input records as Settlement held
// them when it accepted the batch. e.SubmittedAtHeight is the momentum
// that confirmed the batch's send; Settlement received it in a later
// momentum R, the least height whose cursor is past id. The reader
// proves records at R-1 and takes a record R-1 does not hold from the
// inputs Settlement admitted in R before it accepted the batch, read
// from R's Settlement receives only when a record needs one. It first
// checks that R's parent is the momentum it proves at and that R holds
// the same entry for the batch as the confirmed height does; a mismatch
// is a node serving two chains, a plain error. The cursor at R-1 gives
// the first ordinal when no earlier batch of the domain was accepted in
// R. Otherwise each such batch consumed at most MaxBatchInputs
// ordinals, and global indexes rise with ordinal, so the first ordinal
// is the first in that span whose index is at least e's FirstInputSeq:
// found by halving the ordinals proven at R-1, an absent one counting
// as above, then by stepping through R's inputs when the halving ends
// past the proven ones. in is the momentum R that accepted the batch.
// Every error is plain.
func (c *Chain) acceptedInputs(p *poll, id uint64, e *definition.BatchEntry) (start uint64, read ordinalReader, in momentumRef, err error) {
	dom := c.cfg.DomainID

	f := e.SubmittedAtHeight
	if f == 0 || f >= p.h {
		return 0, nil, momentumRef{}, fmt.Errorf("the batch's Settlement entry has submittedAtHeight %d, not between 0 and the confirmed height %d", f, p.h)
	}

	accepted := func(x uint64) (SettlementView, bool, error) {
		v, err := c.viewAt(p, x)
		if err != nil {
			return nil, false, err
		}
		cur, err := v.InputSequenceCursor(dom)
		if err != nil {
			return nil, false, err
		}
		return v, cur.NextBatchId > id, nil
	}
	lo, step := f, uint64(1)
	var hi uint64
	var vR SettlementView
	for {
		x := min(f+step, p.h)
		if x == p.h {
			hi, vR = p.h, p.view
			break
		}
		v, ok, err := accepted(x)
		if err != nil {
			return 0, nil, momentumRef{}, err
		}
		if ok {
			hi, vR = x, v
			break
		}
		lo = x
		step *= 2
	}
	for hi-lo > 1 {
		mid := lo + (hi-lo)/2
		v, ok, err := accepted(mid)
		if err != nil {
			return 0, nil, momentumRef{}, err
		}
		if ok {
			hi, vR = mid, v
		} else {
			lo = mid
		}
	}
	r := hi
	_, _, hashR := vR.Momentum()

	vb, err := c.viewAt(p, r-1)
	if err != nil {
		return 0, nil, momentumRef{}, err
	}
	_, _, hashB := vb.Momentum()
	parent, err := withDeadline(p.ctx, c.readTimeout, func() (types.Hash, error) {
		return c.cfg.Settlement.ParentHash(r, hashR)
	})
	if err != nil {
		return 0, nil, momentumRef{}, err
	}
	if parent != hashB {
		return 0, nil, momentumRef{}, fmt.Errorf("the momentum %d has parent %s, but the node served %s at height %d", r, parent, hashB, r-1)
	}
	if r != p.h {
		eR, ok, err := vR.BatchEntry(dom, id)
		if err != nil {
			return 0, nil, momentumRef{}, err
		}
		if !ok || entryExpect(id, eR) != entryExpect(id, e) {
			return 0, nil, momentumRef{}, fmt.Errorf("batch %d's Settlement entry at height %d differs from the one at the confirmed height %d", id, r, p.h)
		}
	}
	cur, err := vb.InputSequenceCursor(dom)
	if err != nil {
		return 0, nil, momentumRef{}, err
	}
	if cur.NextBatchId > id {
		return 0, nil, momentumRef{}, fmt.Errorf("the cursor's nextBatchId is %d at height %d, below the momentum %d that accepted batch %d", cur.NextBatchId, r-1, r, id)
	}

	proven := viewOrdinals(vb, dom)
	var fetched bool
	var count uint64
	var tail []settlement.AdmittedInput
	read = func(o uint64) (admittedInput, bool, error) {
		a, ok, err := proven(o)
		if err != nil || ok {
			return a, ok, err
		}
		if !fetched {
			key := tailKey{r, hashR, hashB, id}
			if t := c.tail; t.ok && t.key == key {
				count, tail = t.count, t.inputs
			} else {
				n, err := vb.DomainInputCounter(dom)
				if err != nil {
					return admittedInput{}, false, err
				}
				in, err := c.tailInputs(p, key)
				if err != nil {
					return admittedInput{}, false, err
				}
				count, tail = n, in
				c.tail = admittedTail{key, n, in, true}
			}
			fetched = true
		}
		if o >= count && o-count < uint64(len(tail)) {
			in := tail[o-count]
			return admittedInput{in.GlobalIndex, in.Send}, true, nil
		}
		return admittedInput{}, false, nil
	}

	lo = cur.ConsumedInputCount
	if span := id - cur.NextBatchId; span > 0 {
		hi := uint64(math.MaxUint64)
		if span <= (math.MaxUint64-lo)/codec.MaxBatchInputs {
			hi = lo + span*codec.MaxBatchInputs
		}
		for lo < hi {
			mid := lo + (hi-lo)/2
			a, ok, err := proven(mid)
			if err != nil {
				return 0, nil, momentumRef{}, err
			}
			if !ok || a.gidx >= e.FirstInputSeq {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		for {
			a, ok, err := read(lo)
			if err != nil {
				return 0, nil, momentumRef{}, err
			}
			if !ok || a.gidx >= e.FirstInputSeq {
				break
			}
			lo++
		}
	}
	return lo, read, momentumRef{height: r, hash: hashR}, nil
}

// pendingStart returns the ordinal of pending batch id's first input
// at the poll's height: the cursor's consumedInputCount there plus the
// record count of every held batch from the cursor's nextBatchId up to
// id. ok is false when the cursor's nextBatchId is below the first
// held batch, since the engine keeps no record count for a finalized
// batch.
func (c *Chain) pendingStart(p *poll, id uint64) (start uint64, ok bool) {
	if p.next < c.base() {
		return 0, false
	}
	start = p.consumed
	for k := p.next; k < id; k++ {
		start += uint64(len(c.batches[k-c.base()].sends))
	}
	return start, true
}

// checkAdmitted checks that inputs, a batch's records in order, are
// the domain's admitted inputs at ordinals start, start+1, ... as read
// returns them: each record's global input index and send hash equal
// Settlement's record at its ordinal. It first requires the records'
// indexes to rise strictly, as Settlement's do, which reads nothing. A
// record that differs, or indexes that do not rise, return an error
// wrapping errNotAdmitted; an ordinal read reports absent returns one
// wrapping errOrdinalAbsent; a read error returns as is. It reads no
// ordinal c.admitted already holds for start, and keeps each record it
// reads there.
func (c *Chain) checkAdmitted(read ordinalReader, start uint64, inputs []batchInput) error {
	for i := 1; i < len(inputs); i++ {
		if inputs[i].gidx <= inputs[i-1].gidx {
			return fmt.Errorf("record %d is input %d, not above record %d's input %d: %w", i, inputs[i].gidx, i-1, inputs[i-1].gidx, errNotAdmitted)
		}
	}
	if c.admitted.start != start {
		c.admitted = admittedRun{start: start}
	}
	for i, in := range inputs {
		if i == len(c.admitted.inputs) {
			a, ok, err := read(start + uint64(i))
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("record %d: ordinal %d: %w", i, start+uint64(i), errOrdinalAbsent)
			}
			c.admitted.inputs = append(c.admitted.inputs, a)
		}
		a := c.admitted.inputs[i]
		var send types.Hash
		copy(send[:], in.inputData[1:33])
		if a.gidx != in.gidx || a.send != send {
			return fmt.Errorf("record %d is input %d of send %s, but Settlement's record at ordinal %d is input %d of send %s: %w", i, in.gidx, send, start+uint64(i), a.gidx, a.send, errNotAdmitted)
		}
	}
	return nil
}
