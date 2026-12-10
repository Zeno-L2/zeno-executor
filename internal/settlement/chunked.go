package settlement

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
)

// walkPage is how many account blocks one read of a finalize sender's
// chain asks for. A listed block carries its data (up to a 15 KiB
// chunk, hex in JSON) and its paired block, so 64 keeps a page of
// maximum-size blocks well under the client's 32 MiB response bound;
// go-zenon's own maximum of 1024 would not. Re-check that bound before
// raising it.
const walkPage = 64

type startArgs struct {
	DomainId       uint32
	TargetContract types.Hash
	PlasmaLimit    uint64
	PayloadHash    types.Hash
	TotalSize      uint64
	ChunkCount     uint32
}

type chunkArgs struct {
	DomainId    uint32
	PayloadHash types.Hash
	ChunkIndex  uint32
	ChunkHash   types.Hash
	ChunkData   []byte
}

// chunkedFinalize reports whether b calls ChunkedInputFinalize naming
// domainID, and returns the payloadHash it names. A finalize naming
// another domain reports false; the worker's decode faults it.
func chunkedFinalize(b *nom.AccountBlock, domainID uint32) (payloadHash types.Hash, ok bool) {
	m, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil || m.Name != definition.SettlementChunkedInputFinalizeMethodName {
		return types.Hash{}, false
	}
	var p struct {
		DomainId    uint32
		PayloadHash types.Hash
	}
	if err := definition.ABISettlement.UnpackMethod(&p, m.Name, b.Data); err != nil || p.DomainId != domainID {
		return types.Hash{}, false
	}
	return p.PayloadHash, true
}

// sendBlockIn returns the block of dm whose header is listed in dm's
// content with hash, after checking it has no nil descendant and
// hashes to hash. Any failure is a plain error.
func sendBlockIn(dm *nom.DetailedMomentum, hash types.Hash) (*nom.AccountBlock, error) {
	var header *types.AccountHeader
	for _, h := range dm.Momentum.Content {
		if h.Hash == hash {
			header = h
			break
		}
	}
	if header == nil {
		return nil, fmt.Errorf("settlement: momentum at height %d does not list send %s", dm.Momentum.Height, hash)
	}
	for _, b := range dm.AccountBlocks {
		if b == nil || b.Header() != *header {
			continue
		}
		for _, d := range b.DescendantBlocks {
			if d == nil {
				return nil, fmt.Errorf("settlement: send %s at height %d has a nil descendant", hash, dm.Momentum.Height)
			}
		}
		if b.ComputeHash() != hash {
			return nil, fmt.Errorf("settlement: send %s at height %d does not hash to its hash", hash, dm.Momentum.Height)
		}
		return b, nil
	}
	return nil, fmt.Errorf("settlement: node did not return send %s listed at height %d", hash, dm.Momentum.Height)
}

// walkBlock is what the walk keeps of one verified account block: its
// hashes, its confirmation height, and, for a Settlement send, the
// decoded chunked-input arguments without the chunk bytes.
type walkBlock struct {
	hash           types.Hash
	prev           types.Hash
	confirmedAt    uint64
	settlementSend bool
	start          *startArgs
	chunk          *chunkArgs // ChunkData is nil
}

// slimBlock reduces a verified block to a walkBlock.
func slimBlock(b *nom.AccountBlock, confirmedAt uint64) walkBlock {
	wb := walkBlock{hash: b.Hash, prev: b.PreviousHash, confirmedAt: confirmedAt}
	if !settlementSendOf(b, b.Address) {
		return wb
	}
	wb.settlementSend = true
	m, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil {
		return wb
	}
	switch m.Name {
	case definition.SettlementChunkedInputStartMethodName:
		var a startArgs
		if definition.ABISettlement.UnpackMethod(&a, m.Name, b.Data) == nil {
			wb.start = &a
		}
	case definition.SettlementChunkedInputChunkMethodName:
		var a chunkArgs
		if definition.ABISettlement.UnpackMethod(&a, m.Name, b.Data) == nil {
			a.ChunkData = nil
			wb.chunk = &a
		}
	}
	return wb
}

// chainWalk reads the account chain of f's sender downward from
// f.Height-1, a page at a time. Every block is recomputed to its hash
// and must equal the hash the block above it (or f) names; the node's
// own Hash field must equal it too. Verified blocks are kept in shared,
// by height, so a later walk for another finalize of the same sender
// reads only the heights not yet held.
type chainWalk struct {
	f      *nom.AccountBlock
	page   func(from, count uint64) ([]znnd.ConfirmedBlock, error)
	shared map[uint64]walkBlock
	blocks []walkBlock // this walk's blocks, from f.Height-1 downward
	want   types.Hash  // the hash the next block must have
	next   uint64      // the next height to read; 0 below height 1
}

func newChainWalk(f *nom.AccountBlock, page func(from, count uint64) ([]znnd.ConfirmedBlock, error), shared map[uint64]walkBlock) *chainWalk {
	return &chainWalk{f: f, page: page, shared: shared, want: f.PreviousHash, next: f.Height - 1}
}

func (w *chainWalk) linkErr(height uint64) error {
	return fmt.Errorf("settlement: block at height %d of %s does not link to the block above it", height, w.f.Address)
}

// at returns the i-th block below f (0 is height f.Height-1), reading
// pages as needed. ok is false below height 1.
func (w *chainWalk) at(i int) (b walkBlock, ok bool, err error) {
	for len(w.blocks) <= i && w.next >= 1 {
		if wb, held := w.shared[w.next]; held {
			if wb.hash != w.want {
				return walkBlock{}, false, w.linkErr(w.next)
			}
			w.blocks = append(w.blocks, wb)
			w.want = wb.prev
			w.next--
			continue
		}
		from := uint64(1)
		if w.next > walkPage {
			from = w.next - walkPage + 1
		}
		for h := w.next - 1; h >= from; h-- {
			if _, held := w.shared[h]; held {
				from = h + 1
				break
			}
		}
		count := w.next - from + 1
		got, err := w.page(from, count)
		if err != nil {
			return walkBlock{}, false, err
		}
		if uint64(len(got)) != count {
			return walkBlock{}, false, fmt.Errorf("settlement: node returned %d blocks of %s from height %d, want %d", len(got), w.f.Address, from, count)
		}
		for j := len(got) - 1; j >= 0; j-- {
			height := from + uint64(j)
			cb := got[j]
			if cb.Block == nil {
				return walkBlock{}, false, w.linkErr(height)
			}
			for _, d := range cb.Block.DescendantBlocks {
				if d == nil {
					return walkBlock{}, false, w.linkErr(height)
				}
			}
			if h := cb.Block.ComputeHash(); h != w.want || cb.Block.Hash != h {
				return walkBlock{}, false, w.linkErr(height)
			}
			wb := slimBlock(cb.Block, cb.ConfirmedAt)
			w.shared[height] = wb
			w.blocks = append(w.blocks, wb)
			w.want = wb.prev
			w.next = height - 1
		}
	}
	if i >= len(w.blocks) {
		return walkBlock{}, false, nil
	}
	return w.blocks[i], true, nil
}

// settlementSendOf reports whether b is a user send from sender to
// Settlement, whatever its method.
func settlementSendOf(b *nom.AccountBlock, sender types.Address) bool {
	return b.BlockType == nom.BlockTypeUserSend && b.Address == sender && b.ToAddress == types.SettlementContract
}

// startFor returns b's arguments when b is a ChunkedInputStart send for
// the key (domainID, payloadHash).
func startFor(b walkBlock, domainID uint32, payloadHash types.Hash) (startArgs, bool) {
	if b.start == nil || b.start.DomainId != domainID || b.start.PayloadHash != payloadHash {
		return startArgs{}, false
	}
	return *b.start, true
}

// chunkFor returns b's arguments when b is a ChunkedInputChunk send for
// the key (domainID, payloadHash). ChunkData is nil.
func chunkFor(b walkBlock, domainID uint32, payloadHash types.Hash) (chunkArgs, bool) {
	if b.chunk == nil || b.chunk.DomainId != domainID || b.chunk.PayloadHash != payloadHash {
		return chunkArgs{}, false
	}
	return *b.chunk, true
}

// inCSends returns the sender's sends that Settlement received
// successfully in momentum C before f, in receive order. These are the
// run of the sender's Settlement sends directly below f whose hashes are
// in received; a send is kept when it is in succeeded too. received
// and succeeded are the FromBlockHash sets of C's Settlement receives
// and of its successful ones. The run also ends at the first successful
// Start for the key (domainID, payloadHash), which supersedes every
// older send.
func inCSends(height uint64, f *nom.AccountBlock, domainID uint32, payloadHash types.Hash, w *chainWalk, received, succeeded map[types.Hash]bool) ([]walkBlock, error) {
	if !succeeded[f.Hash] {
		return nil, halted(height, "domain finalize %s is not a successful Settlement receive at height %d", f.Hash, height)
	}
	var run []walkBlock
	for i := 0; ; i++ {
		cb, ok, err := w.at(i)
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		if !cb.settlementSend {
			continue
		}
		if !received[cb.hash] {
			break
		}
		if succeeded[cb.hash] {
			run = append(run, cb)
			// A successful Start for the key supersedes everything
			// below it, so the run needs nothing older.
			if _, isStart := startFor(cb, domainID, payloadHash); isStart {
				break
			}
		}
	}
	for i, j := 0, len(run)-1; i < j; i, j = i+1, j-1 {
		run[i], run[j] = run[j], run[i]
	}
	return run, nil
}

// chunkedAttempt is the chunked-input attempt a finalize consumed: its
// Start's arguments, and the ChunkHash Settlement stored for each
// chunk_index.
type chunkedAttempt struct {
	targetContract types.Hash
	plasmaLimit    uint64
	totalSize      uint64
	chunkHashes    []types.Hash // one per chunk_index; its length is chunk_count
}

// maxChunkCount is the most chunks one chunked input can have: the
// Core ceiling on max_chunked_payload split into MaxChunkData pieces,
// rounded up. It is derived from Settlement's constants. A larger
// count cannot have been admitted, so attemptAt refuses it before it
// sizes an allocation.
var maxChunkCount = (constants.MaxRuntimeValueCeiling + constants.MaxChunkData - 1) / constants.MaxChunkData

// attemptAt returns the attempt the finalize f consumed at the momentum
// at height. inC is inCSends' result. prevRecord reads the record for
// f's key at height-1, and prevChunk reads one stored ChunkHash there.
// Neither is called when inC holds a successful Start for the key.
func attemptAt(height uint64, f *nom.AccountBlock, domainID uint32, payloadHash types.Hash, inC []walkBlock,
	prevRecord func() (*definition.ChunkedInputRecord, bool, error),
	prevChunk func(startHeight uint64, index uint32) (types.Hash, bool, error)) (chunkedAttempt, error) {
	var a chunkedAttempt
	var count uint32
	started := false
	filled := map[uint32]types.Hash{}
	for _, b := range inC {
		if s, ok := startFor(b, domainID, payloadHash); ok {
			a.targetContract, a.plasmaLimit, a.totalSize = s.TargetContract, s.PlasmaLimit, s.TotalSize
			count = s.ChunkCount
			started = true
			filled = map[uint32]types.Hash{}
			continue
		}
		if c, ok := chunkFor(b, domainID, payloadHash); ok {
			if started && c.ChunkIndex >= count {
				return a, halted(height, "domain %d finalize %s: Settlement accepted chunk %d of %d", domainID, f.Hash, c.ChunkIndex, count)
			}
			filled[c.ChunkIndex] = c.ChunkHash
		}
	}
	var startHeight uint64
	if !started {
		rec, ok, err := prevRecord()
		if err != nil {
			return a, err
		}
		if !ok {
			return a, halted(height, "domain %d finalize %s: no chunked-input record at height %d and no Start in this momentum", domainID, f.Hash, height-1)
		}
		a.targetContract, a.plasmaLimit, a.totalSize = rec.TargetContract, rec.PlasmaLimit, rec.TotalSize
		count, startHeight = rec.ChunkCount, rec.StartHeight
		for i := range filled {
			if i >= count {
				return a, halted(height, "domain %d finalize %s: Settlement accepted chunk %d of %d", domainID, f.Hash, i, count)
			}
		}
	}
	if count > maxChunkCount {
		return a, halted(height, "domain %d finalize %s: chunk count %d exceeds Settlement's maximum %d", domainID, f.Hash, count, maxChunkCount)
	}
	a.chunkHashes = make([]types.Hash, count)
	for i := uint32(0); i < count; i++ {
		if h, ok := filled[i]; ok {
			a.chunkHashes[i] = h
			continue
		}
		if started {
			return a, halted(height, "domain %d finalize %s: chunk %d has no accepted send", domainID, f.Hash, i)
		}
		h, ok, err := prevChunk(startHeight, i)
		if err != nil {
			return a, err
		}
		if !ok {
			return a, halted(height, "domain %d finalize %s: chunk %d of the record started at %d is not stored at height %d", domainID, f.Hash, i, startHeight, height-1)
		}
		a.chunkHashes[i] = h
	}
	return a, nil
}

// findChunkedSends searches w, from its top, for a Start send for the
// key with a's arguments and, per chunk_index, a chunk send for the key
// whose ChunkHash is a's. It stops as soon as it holds them all.
func findChunkedSends(height uint64, f *nom.AccountBlock, domainID uint32, payloadHash types.Hash, a chunkedAttempt, w *chainWalk) ([]ledger.SendRef, error) {
	n := len(a.chunkHashes)
	var start *ledger.SendRef
	chunks := make([]*ledger.SendRef, n)
	missing := n
	ref := func(cb walkBlock) (*ledger.SendRef, error) {
		if cb.confirmedAt == 0 {
			return nil, fmt.Errorf("settlement: send %s of %s is not confirmed by a momentum", cb.hash, f.Address)
		}
		return &ledger.SendRef{Hash: cb.hash, Height: cb.confirmedAt}, nil
	}
	for i := 0; start == nil || missing > 0; i++ {
		cb, ok, err := w.at(i)
		if err != nil {
			return nil, err
		}
		if !ok {
			what := "ChunkedInputStart with the attempt's arguments"
			if start != nil {
				for j, c := range chunks {
					if c == nil {
						what = fmt.Sprintf("ChunkedInputChunk for index %d with the accepted hash", j)
						break
					}
				}
			}
			return nil, halted(height, "domain %d finalize %s: its sender's chain holds no %s", domainID, f.Hash, what)
		}
		if start == nil {
			if s, ok := startFor(cb, domainID, payloadHash); ok &&
				s.TargetContract == a.targetContract && s.PlasmaLimit == a.plasmaLimit &&
				s.TotalSize == a.totalSize && uint64(s.ChunkCount) == uint64(n) {
				if start, err = ref(cb); err != nil {
					return nil, err
				}
				continue
			}
		}
		if c, ok := chunkFor(cb, domainID, payloadHash); ok &&
			uint64(c.ChunkIndex) < uint64(n) && chunks[c.ChunkIndex] == nil && c.ChunkHash == a.chunkHashes[c.ChunkIndex] {
			if chunks[c.ChunkIndex], err = ref(cb); err != nil {
				return nil, err
			}
			missing--
		}
	}
	refs := []ledger.SendRef{*start}
	for _, c := range chunks {
		refs = append(refs, *c)
	}
	return refs, nil
}

// checkListed returns a plain error unless, for every ref, the
// hash-checked momentum at ref.Height lists a block of sender with hash
// ref.Hash in its content.
func checkListed(refs []ledger.SendRef, sender types.Address, momentum func(height uint64) (*nom.Momentum, error)) error {
	for _, ref := range refs {
		mm, err := momentum(ref.Height)
		if err != nil {
			return err
		}
		listed := false
		for _, h := range mm.Content {
			if h.Hash == ref.Hash && h.Address == sender {
				listed = true
				break
			}
		}
		if !listed {
			return fmt.Errorf("settlement: node's momentum at height %d does not list chunk send %s", ref.Height, ref.Hash)
		}
	}
	return nil
}

// chunkedDeps are the node and state reads chunkedSources makes.
type chunkedDeps struct {
	page       func(addr types.Address, from, count uint64) ([]znnd.ConfirmedBlock, error)
	prevRecord func(domainID uint32, caller types.Address, payloadHash types.Hash) (*definition.ChunkedInputRecord, bool, error)
	prevChunk  func(key definition.ChunkedInputChunkKey) (types.Hash, bool, error)
	momentum   func(height uint64) (*nom.Momentum, error)
	// chains holds each sender's verified blocks by height, so finalizes
	// of one sender in a momentum share their reads. A nil map gives
	// each finalize its own.
	chains map[types.Address]map[uint64]walkBlock
}

// chainOf returns the shared block map of addr.
func (d chunkedDeps) chainOf(addr types.Address) map[uint64]walkBlock {
	if d.chains == nil {
		return map[uint64]walkBlock{}
	}
	c, ok := d.chains[addr]
	if !ok {
		c = map[uint64]walkBlock{}
		d.chains[addr] = c
	}
	return c
}

// attemptOf returns attemptAt's attempt for f's key, reading the
// record and its chunk hashes at height-1 through d.
func attemptOf(height uint64, f *nom.AccountBlock, domainID uint32, payloadHash types.Hash, inC []walkBlock, d chunkedDeps) (chunkedAttempt, error) {
	key := definition.ChunkedInputRecordKey{DomainId: domainID, Caller: f.Address, PayloadHash: payloadHash}
	return attemptAt(height, f, domainID, payloadHash, inC,
		func() (*definition.ChunkedInputRecord, bool, error) {
			return d.prevRecord(domainID, f.Address, payloadHash)
		},
		func(startHeight uint64, index uint32) (types.Hash, bool, error) {
			return d.prevChunk(definition.ChunkedInputChunkKey{ChunkedInputRecordKey: key, StartHeight: startHeight, ChunkIndex: index})
		})
}

// inCRun returns the sends of f's sender that Settlement received
// successfully before f in one momentum, in receive order, from the
// newest successful Start for the key (domainID, payloadHash) on.
// before holds the momentum's hash-checked Settlement receive blocks
// that precede f's receive, in ascending Height. send returns the
// hash-checked block of a send hash; only successful receives are
// fetched. Settlement receives each sender's sends in chain order, so
// this is inCSends' run, read without the sender's chain.
func inCRun(f *nom.AccountBlock, domainID uint32, payloadHash types.Hash, before []*nom.AccountBlock, send func(types.Hash) (*nom.AccountBlock, error)) ([]walkBlock, error) {
	var run []walkBlock
	for _, rb := range before {
		if !bytes.Equal(rb.Data, receiveSuccess) {
			continue
		}
		b, err := send(rb.FromBlockHash)
		if err != nil {
			return nil, err
		}
		if b.Address != f.Address {
			continue
		}
		wb := slimBlock(b, 0)
		// A successful Start for the key supersedes every send before it.
		if _, isStart := startFor(wb, domainID, payloadHash); isStart {
			run = run[:0]
		}
		run = append(run, wb)
	}
	return run, nil
}

// finalizeArgsOf returns the kind-8 arguments of the finalize f that
// the momentum at height received. receives are that momentum's
// hash-checked Settlement receive blocks in ascending Height, and
// send returns the hash-checked block of a send hash. admitted is
// false, with no read made, when the momentum's receive of f failed.
// f not calling ChunkedInputFinalize for domainID, or the momentum
// not receiving f, is a plain error.
func finalizeArgsOf(ctx context.Context, height uint64, f *nom.AccountBlock, domainID uint32, receives []*nom.AccountBlock, send func(types.Hash) (*nom.AccountBlock, error), d chunkedDeps) (args codec.ChunkedInputFinalizeArgs, admitted bool, err error) {
	payloadHash, ok := chunkedFinalize(f, domainID)
	if !ok {
		return args, false, fmt.Errorf("settlement: send %s does not call ChunkedInputFinalize for domain %d", f.Hash, domainID)
	}
	i := -1
	for j, rb := range receives {
		if rb.FromBlockHash == f.Hash {
			i = j
			break
		}
	}
	if i < 0 {
		return args, false, fmt.Errorf("settlement: momentum at height %d holds no Settlement receive of send %s", height, f.Hash)
	}
	if !bytes.Equal(receives[i].Data, receiveSuccess) {
		return codec.ChunkedInputFinalizeArgs{}, false, nil
	}
	// Each node read first checks ctx, so an abandoned bind stops within
	// one read of ctx ending.
	rawSend, rawRecord, rawChunk := send, d.prevRecord, d.prevChunk
	send = func(h types.Hash) (*nom.AccountBlock, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return rawSend(h)
	}
	d.prevRecord = func(domainID uint32, caller types.Address, payloadHash types.Hash) (*definition.ChunkedInputRecord, bool, error) {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		return rawRecord(domainID, caller, payloadHash)
	}
	d.prevChunk = func(key definition.ChunkedInputChunkKey) (types.Hash, bool, error) {
		if err := ctx.Err(); err != nil {
			return types.Hash{}, false, err
		}
		return rawChunk(key)
	}
	inC, err := inCRun(f, domainID, payloadHash, receives[:i], send)
	if err != nil {
		return args, false, err
	}
	a, err := attemptOf(height, f, domainID, payloadHash, inC, d)
	if err != nil {
		return args, false, err
	}
	var hashes []byte
	for _, h := range a.chunkHashes {
		hashes = append(hashes, h[:]...)
	}
	return codec.ChunkedInputFinalizeArgs{
		TargetContract: a.targetContract,
		PlasmaLimit:    a.plasmaLimit,
		PayloadHash:    payloadHash,
		TotalSize:      a.totalSize,
		ChunksHash:     types.NewHash(hashes),
	}, true, nil
}

// FinalizeArgs returns the kind-8 arguments Settlement folded into
// domainID's input chain when the momentum at height received the
// ChunkedInputFinalize send f: the consumed attempt's
// target_contract, plasma_limit and total_size, f's payload_hash, and
// the SHA3-256 of the attempt's chunk hashes in chunk_index order. f
// must be hash-checked. It reads the momentum at height, the send of
// each successful Settlement receive before f's in it and, when those
// hold no Start for f's key, the record and chunk hashes proven at
// height-1. It reads no account chain. admitted is false when that
// momentum's receive of f failed. A momentum that holds no receive of
// f, a failed node read and a momentum that changes during the reads
// are plain errors; a proof that does not verify, or Settlement state
// that contradicts the receives, wraps recovery.ErrHalted. It checks
// ctx before each node read, and ctx ending is a plain error.
func (r *Reader) FinalizeArgs(ctx context.Context, domainID uint32, f *nom.AccountBlock, height uint64) (args codec.ChunkedInputFinalizeArgs, admitted bool, err error) {
	if err := ctx.Err(); err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	ms, err := r.c.DetailedMomentumsByHeight(height, 1)
	if err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	m, err := checkedMomentum(ms, height)
	if err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	_, _, _, receives, err := settlementReceives(ms, height, m.Hash)
	if err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	// The attempt reads no momentum by height, so the lookup is nil.
	args, admitted, err = finalizeArgsOf(ctx, height, f, domainID, receives, func(h types.Hash) (*nom.AccountBlock, error) {
		return r.receivedSend(h, height)
	}, r.chunkedDeps(m, nil))
	if err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	if err := r.unchanged(height, m.Hash); err != nil {
		return codec.ChunkedInputFinalizeArgs{}, false, err
	}
	return args, admitted, nil
}

// chunkedSources names the sources of the finalize f, admitted at the
// momentum at height, for its domainID and payloadHash: the walk, the
// in-C run, the attempt, the search and the listing check, in that
// order.
func chunkedSources(height uint64, f *nom.AccountBlock, domainID uint32, payloadHash types.Hash, received, succeeded map[types.Hash]bool, d chunkedDeps) ([]ledger.SendRef, error) {
	w := newChainWalk(f, func(from, count uint64) ([]znnd.ConfirmedBlock, error) {
		return d.page(f.Address, from, count)
	}, d.chainOf(f.Address))
	inC, err := inCSends(height, f, domainID, payloadHash, w, received, succeeded)
	if err != nil {
		return nil, err
	}
	a, err := attemptOf(height, f, domainID, payloadHash, inC, d)
	if err != nil {
		return nil, err
	}
	refs, err := findChunkedSends(height, f, domainID, payloadHash, a, w)
	if err != nil {
		return nil, err
	}
	if err := checkListed(refs, f.Address, d.momentum); err != nil {
		return nil, err
	}
	return refs, nil
}

// parentView returns a view of Settlement storage at m.Height-1, and a
// guard for its proven reads.
func (r *Reader) parentView(m *nom.Momentum) (v *View, guard func(error) error, err error) {
	parent := m.Height - 1
	ms, err := r.c.DetailedMomentumsByHeight(parent, 1)
	if err != nil {
		return nil, nil, err
	}
	mm, err := checkedMomentum(ms, parent)
	if err != nil {
		return nil, nil, err
	}
	if mm.Hash != m.PreviousHash {
		return nil, nil, fmt.Errorf("settlement: node's momentum at height %d does not link to height %d", parent, m.Height)
	}
	if mm.Version < nom.StateRootMomentumVersion {
		return nil, nil, halted(parent, "momentum version %d predates StateRootSpork but follows a Settlement block at height %d", mm.Version, m.Height)
	}
	v = &View{Height: parent, c: r.c, root: mm.StateRoot, time: mm.TimestampUnix, hash: mm.Hash}
	guard = func(err error) error {
		if err != nil && errors.Is(err, recovery.ErrHalted) {
			if uerr := r.unchanged(parent, m.PreviousHash); uerr != nil {
				return uerr
			}
		}
		return err
	}
	return v, guard, nil
}

// chunkedDeps returns the reads chunkedSources makes for one Assignment
// call at m. momentum is that call's cached momentum lookup. The C-1
// view is built at most once, on the first prevRecord or prevChunk
// call.
func (r *Reader) chunkedDeps(m *nom.Momentum, momentum func(height uint64) (*nom.Momentum, error)) chunkedDeps {
	var (
		v     *View
		guard func(error) error
		verr  error
		built bool
	)
	parent := func() (*View, func(error) error, error) {
		if !built {
			v, guard, verr = r.parentView(m)
			built = true
		}
		return v, guard, verr
	}
	return chunkedDeps{
		page: r.c.AccountBlocksByHeight,
		prevRecord: func(domainID uint32, caller types.Address, payloadHash types.Hash) (*definition.ChunkedInputRecord, bool, error) {
			pv, g, err := parent()
			if err != nil {
				return nil, false, err
			}
			rec, ok, err := pv.ChunkedInputRecord(domainID, caller, payloadHash)
			return rec, ok, g(err)
		},
		prevChunk: func(key definition.ChunkedInputChunkKey) (types.Hash, bool, error) {
			pv, g, err := parent()
			if err != nil {
				return types.Hash{}, false, err
			}
			h, ok, err := pv.ChunkedInputChunk(key)
			return h, ok, g(err)
		},
		momentum: momentum,
		chains:   map[types.Address]map[uint64]walkBlock{},
	}
}
