package settlement

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

var (
	addrA = types.Address{0xA1}
	addrB = types.Address{0xB1}

	payloadP = types.Hash{0x51}
	targetT  = types.Hash{0x52}
)

const (
	plasmaL = 900
	sizeS   = 3000
)

func hashN(n byte) types.Hash { return types.Hash{0xC0, n} }

func mkSend(to types.Address, data []byte) *nom.AccountBlock {
	return &nom.AccountBlock{BlockType: nom.BlockTypeUserSend, ToAddress: to, Data: data, Amount: big.NewInt(0)}
}

func mkSettlement(method string, args ...any) *nom.AccountBlock {
	return mkSend(types.SettlementContract, definition.ABISettlement.PackMethodPanic(method, args...))
}

func mkStart(domain uint32, payload, target types.Hash, plasma, size uint64, count uint32) *nom.AccountBlock {
	return mkSettlement(definition.SettlementChunkedInputStartMethodName, domain, target, plasma, payload, size, count)
}

func mkChunk(domain uint32, payload types.Hash, index uint32, chunkHash types.Hash) *nom.AccountBlock {
	return mkSettlement(definition.SettlementChunkedInputChunkMethodName, domain, payload, index, chunkHash, []byte{byte(index), 1})
}

func mkFinalize(domain uint32, payload types.Hash) *nom.AccountBlock {
	return mkSettlement(definition.SettlementChunkedInputFinalizeMethodName, domain, payload)
}

// stdStart and stdChunk are the Start and chunk sends of the attempt most tests accept.
func stdStart(count uint32) *nom.AccountBlock {
	return mkStart(1, payloadP, targetT, plasmaL, sizeS, count)
}

func stdChunk(index uint32, h types.Hash) *nom.AccountBlock { return mkChunk(1, payloadP, index, h) }

func mkOther() *nom.AccountBlock { return mkSend(types.Address{0x77}, []byte{9}) }

func mkCallL2() *nom.AccountBlock {
	return mkSettlement(definition.SettlementCallL2MethodName, uint32(1), targetT, uint64(5), []byte{1})
}

// linkChain gives blocks the address, heights 1..n, PreviousHash links
// and hashes of one account chain, and returns them.
func linkChain(addr types.Address, blocks ...*nom.AccountBlock) []*nom.AccountBlock {
	var prev types.Hash
	for i, b := range blocks {
		b.Address = addr
		b.Height = uint64(i + 1)
		b.PreviousHash = prev
		b.Hash = b.ComputeHash()
		prev = b.Hash
	}
	return blocks
}

// repeatOthers returns n unrelated sends, alternating sends to another
// address and Settlement calls of another method.
func repeatOthers(n int) []*nom.AccountBlock {
	var out []*nom.AccountBlock
	for i := 0; i < n; i++ {
		if i%2 == 0 {
			out = append(out, mkOther())
		} else {
			out = append(out, mkCallL2())
		}
	}
	return out
}

func hashSet(blocks ...*nom.AccountBlock) map[types.Hash]bool {
	s := map[types.Hash]bool{}
	for _, b := range blocks {
		s[b.Hash] = true
	}
	return s
}

// pager serves account chains by address, records every page call, and
// gives each block ConfirmedAt 100 + height.
type pager struct {
	chains map[types.Address][]*nom.AccountBlock
	calls  []pageCall
	// edit, when set, rewrites each served page.
	edit func(from, count uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error)
}

type pageCall struct {
	addr        types.Address
	from, count uint64
}

func newPager(chains ...[]*nom.AccountBlock) *pager {
	p := &pager{chains: map[types.Address][]*nom.AccountBlock{}}
	for _, c := range chains {
		p.chains[c[0].Address] = c
	}
	return p
}

func (p *pager) page(addr types.Address, from, count uint64) ([]znnd.ConfirmedBlock, error) {
	p.calls = append(p.calls, pageCall{addr, from, count})
	chain := p.chains[addr]
	var out []znnd.ConfirmedBlock
	for h := from; h < from+count && h <= uint64(len(chain)); h++ {
		b := chain[h-1].Copy()
		out = append(out, znnd.ConfirmedBlock{Block: b, ConfirmedAt: 100 + h})
	}
	if p.edit != nil {
		return p.edit(from, count, out)
	}
	return out, nil
}

func (p *pager) walk(f *nom.AccountBlock) *chainWalk {
	return newChainWalk(f, func(from, count uint64) ([]znnd.ConfirmedBlock, error) { return p.page(f.Address, from, count) }, map[uint64]walkBlock{})
}

func (p *pager) rangesOf(addr types.Address) [][2]uint64 {
	var out [][2]uint64
	for _, c := range p.calls {
		if c.addr == addr {
			out = append(out, [2]uint64{c.from, c.count})
		}
	}
	return out
}

func TestChunkedFinalize(t *testing.T) {
	for _, tc := range []struct {
		name   string
		b      *nom.AccountBlock
		domain uint32
		want   bool
	}{
		{"finalize for the domain", mkFinalize(1, payloadP), 1, true},
		{"finalize for another domain", mkFinalize(1, payloadP), 2, false},
		{"CallL2", mkCallL2(), 1, false},
		{"Start", stdStart(2), 1, false},
		{"chunk", stdChunk(0, hashN(1)), 1, false},
		{"empty data", mkSend(types.SettlementContract, nil), 1, false},
		{"undecodable arguments", mkSend(types.SettlementContract, append(definition.ABISettlement.PackMethodPanic(definition.SettlementChunkedInputFinalizeMethodName, uint32(1), payloadP)[:4], 1, 2)), 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := chunkedFinalize(tc.b, tc.domain)
			if ok != tc.want {
				t.Fatalf("chunkedFinalize ok = %v, want %v", ok, tc.want)
			}
			if ok && got != payloadP {
				t.Fatalf("payload hash = %s, want %s", got, payloadP)
			}
			if !ok && got != (types.Hash{}) {
				t.Fatalf("payload hash = %s on false, want zero", got)
			}
		})
	}
}

func TestSendBlockIn(t *testing.T) {
	fx := znndtest.Load(t)
	sh := fx.Assignment.SendHeight
	dm := func() *nom.DetailedMomentum { return fx.DetailedMomentum(t, sh) }

	for _, e := range fx.Assignment.Entries {
		b, err := sendBlockIn(dm(), e.SourceAccountBlockHash)
		if err != nil || b == nil || b.Hash != e.SourceAccountBlockHash || b.ComputeHash() != e.SourceAccountBlockHash {
			t.Fatalf("sendBlockIn(%s) = %v, %v; want that block", e.SourceAccountBlockHash, b, err)
		}
	}

	send := fx.Assignment.Entries[0].SourceAccountBlockHash
	t.Run("hash not in the content", func(t *testing.T) {
		_, err := sendBlockIn(dm(), types.Hash{0x0F})
		mustPlain(t, "unlisted hash", err)
	})
	t.Run("listed block omitted from the blocks", func(t *testing.T) {
		d := dm()
		var kept []*nom.AccountBlock
		for _, b := range d.AccountBlocks {
			if b.Hash != send {
				kept = append(kept, b)
			}
		}
		if len(kept) == len(d.AccountBlocks) {
			t.Fatalf("fixture blocks of momentum %d lack send %s", sh, send)
		}
		d.AccountBlocks = kept
		_, err := sendBlockIn(d, send)
		mustPlain(t, "omitted block", err)
	})
	t.Run("block with a nil descendant", func(t *testing.T) {
		d := dm()
		for _, b := range d.AccountBlocks {
			if b.Hash == send {
				b.DescendantBlocks = append(b.DescendantBlocks, nil)
			}
		}
		_, err := sendBlockIn(d, send)
		mustPlain(t, "nil descendant", err)
	})
	t.Run("block that does not hash to its listed hash", func(t *testing.T) {
		d := dm()
		for _, b := range d.AccountBlocks {
			if b.Hash == send {
				b.Data = append(b.Data, 0xFF)
			}
		}
		_, err := sendBlockIn(d, send)
		mustPlain(t, "altered block", err)
	})
	t.Run("nil entry among the blocks is skipped", func(t *testing.T) {
		d := dm()
		d.AccountBlocks = append([]*nom.AccountBlock{nil}, d.AccountBlocks...)
		if b, err := sendBlockIn(d, send); err != nil || b == nil || b.Hash != send {
			t.Fatalf("sendBlockIn = %v, %v; want the send", b, err)
		}
	})
}

func TestInCSends(t *testing.T) {
	h0, h1 := hashN(0), hashN(1)
	sentinel := errors.New("node unreachable")

	type row struct {
		name string
		// build returns the chain, with the finalize last, the sends of the
		// chain that are the expected run (in chain order), and the
		// received and succeeded sets.
		build func() (chain []*nom.AccountBlock, want []*nom.AccountBlock, received, succeeded map[types.Hash]bool)
		calls int // expected page calls, 0 to skip the check
		halts bool
		err   error
	}
	rows := []row{
		{name: "plain run", build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, c0, c1, f := stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP)
			ch := linkChain(addrA, s, c0, c1, f)
			all := hashSet(s, c0, c1, f)
			return ch, []*nom.AccountBlock{s, c0, c1}, all, all
		}},
		{name: "run stops at a send received in an earlier momentum", calls: 1, build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			blocks := repeatOthers(100)
			s, c0, c1, f := stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP)
			blocks = append(blocks, s, c0, c1, f)
			ch := linkChain(addrA, blocks...)
			inC := hashSet(c0, c1, f)
			return ch, []*nom.AccountBlock{c0, c1}, inC, inC
		}},
		{name: "run ends at a successful Start without reading older history", calls: 1, build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			blocks := repeatOthers(200)
			s, c0, c1, f := stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP)
			blocks = append(blocks, s, c0, c1, f)
			ch := linkChain(addrA, blocks...)
			all := hashSet(s, c0, c1, f)
			return ch, []*nom.AccountBlock{s, c0, c1}, all, all
		}},
		{name: "run stops at the first unreceived send, not a later one", build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, c0, c1, f := stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP)
			ch := linkChain(addrA, s, c0, c1, f)
			inC := hashSet(s, c1, f)
			return ch, []*nom.AccountBlock{c1}, inC, inC
		}},
		{name: "failed receive inside the run is skipped and the run continues", build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, c1, c0, f := stdStart(2), stdChunk(1, h1), stdChunk(0, h0), mkFinalize(1, payloadP)
			ch := linkChain(addrA, s, c1, c0, f)
			return ch, []*nom.AccountBlock{s, c1}, hashSet(s, c1, c0, f), hashSet(s, c1, f)
		}},
		{name: "blocks that are not Settlement sends are skipped", build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, c0, f := stdStart(2), stdChunk(0, h0), mkFinalize(1, payloadP)
			recv := &nom.AccountBlock{BlockType: nom.BlockTypeUserReceive, ToAddress: types.SettlementContract, Amount: big.NewInt(0)}
			ch := linkChain(addrA, s, mkCallL2(), mkOther(), recv, c0, mkOther(), f)
			inC := hashSet(s, c0, f)
			// The CallL2 below c0 is a Settlement send that C did not receive, so it ends the run.
			return ch, []*nom.AccountBlock{c0}, inC, inC
		}},
		{name: "other-method Settlement sends received in C are in the run", build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			call, s, f := mkCallL2(), stdStart(1), mkFinalize(1, payloadP)
			ch := linkChain(addrA, mkOther(), s, mkOther(), call, f)
			all := hashSet(call, s, f)
			return ch, []*nom.AccountBlock{s, call}, all, all
		}},
		{name: "finalize alone", calls: 0, build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			f := mkFinalize(1, payloadP)
			ch := linkChain(addrA, f)
			return ch, nil, hashSet(f), hashSet(f)
		}},
		{name: "finalize not a successful receive halts", halts: true, build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, f := stdStart(1), mkFinalize(1, payloadP)
			ch := linkChain(addrA, s, f)
			return ch, nil, hashSet(s, f), hashSet(s)
		}},
		{name: "finalize not received at all halts", halts: true, build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, f := stdStart(1), mkFinalize(1, payloadP)
			ch := linkChain(addrA, s, f)
			return ch, nil, hashSet(s), hashSet(s)
		}},
		{name: "page error is returned unchanged", err: sentinel, build: func() ([]*nom.AccountBlock, []*nom.AccountBlock, map[types.Hash]bool, map[types.Hash]bool) {
			s, f := stdStart(1), mkFinalize(1, payloadP)
			ch := linkChain(addrA, s, f)
			all := hashSet(s, f)
			return ch, nil, all, all
		}},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			chain, want, received, succeeded := tc.build()
			f := chain[len(chain)-1]
			p := newPager(chain)
			if tc.err != nil {
				p.edit = func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) { return nil, tc.err }
			}
			got, err := inCSends(500, f, 1, payloadP, p.walk(f), received, succeeded)
			switch {
			case tc.halts:
				mustHalt(t, tc.name, err)
				return
			case tc.err != nil:
				if err != tc.err {
					t.Fatalf("err = %v, want %v unchanged", err, tc.err)
				}
				return
			case err != nil:
				t.Fatalf("inCSends: %v", err)
			}
			var gotHashes, wantHashes []types.Hash
			for _, b := range got {
				gotHashes = append(gotHashes, b.hash)
			}
			for _, b := range want {
				wantHashes = append(wantHashes, b.Hash)
			}
			if !reflect.DeepEqual(gotHashes, wantHashes) {
				t.Fatalf("run = %v, want %v", gotHashes, wantHashes)
			}
			if tc.calls != 0 && len(p.calls) != tc.calls {
				t.Fatalf("%d page calls %v, want %d", len(p.calls), p.calls, tc.calls)
			}
		})
	}
}

// attemptFakes are prevRecord and prevChunk fakes that count calls.
type attemptFakes struct {
	rec         *definition.ChunkedInputRecord
	chunks      map[uint32]types.Hash // by chunk_index, stored under startHeight
	startHeight uint64
	recErr      error
	chunkErr    error

	recCalls, chunkCalls int
	chunkKeys            [][2]uint64
}

func (f *attemptFakes) prevRecord() (*definition.ChunkedInputRecord, bool, error) {
	f.recCalls++
	if f.recErr != nil {
		return nil, false, f.recErr
	}
	return f.rec, f.rec != nil, nil
}

func (f *attemptFakes) prevChunk(startHeight uint64, index uint32) (types.Hash, bool, error) {
	f.chunkCalls++
	f.chunkKeys = append(f.chunkKeys, [2]uint64{startHeight, uint64(index)})
	if f.chunkErr != nil {
		return types.Hash{}, false, f.chunkErr
	}
	if startHeight != f.startHeight {
		return types.Hash{}, false, nil
	}
	h, ok := f.chunks[index]
	return h, ok, nil
}

func storedRecord(count uint32) *definition.ChunkedInputRecord {
	return &definition.ChunkedInputRecord{
		TargetContract: types.Hash{0x61}, PlasmaLimit: 11, TotalSize: 22, ChunkCount: count, StartHeight: 50,
	}
}

func TestAttemptAt(t *testing.T) {
	h0, h1 := hashN(10), hashN(11)
	f := linkChain(addrA, mkFinalize(1, payloadP))[0]
	node := errors.New("node unreachable")

	type row struct {
		name      string
		inC       func() []*nom.AccountBlock
		fakes     func() *attemptFakes
		want      *chunkedAttempt
		wantRec   int
		wantChunk int
		halts     bool
		err       error
	}
	storedBoth := func() *attemptFakes {
		return &attemptFakes{rec: storedRecord(2), startHeight: 50, chunks: map[uint32]types.Hash{0: h0, 1: h1}}
	}
	recArgs := chunkedAttempt{targetContract: types.Hash{0x61}, plasmaLimit: 11, totalSize: 22}
	startArgs := chunkedAttempt{targetContract: targetT, plasmaLimit: plasmaL, totalSize: sizeS}
	with := func(a chunkedAttempt, hs ...types.Hash) *chunkedAttempt { a.chunkHashes = hs; return &a }
	none := func() *attemptFakes { return &attemptFakes{} }

	rows := []row{
		{name: "all stored at the previous momentum", inC: func() []*nom.AccountBlock { return nil }, fakes: storedBoth,
			want: with(recArgs, h0, h1), wantRec: 1, wantChunk: 2},
		{name: "chunk hashes are read under the record's start height", inC: func() []*nom.AccountBlock { return nil },
			fakes: func() *attemptFakes { x := storedBoth(); x.startHeight = 49; return x }, halts: true, wantRec: 1, wantChunk: 1},
		{name: "mixed: chunk 0 stored and chunk 1 received in C", inC: func() []*nom.AccountBlock { return []*nom.AccountBlock{stdChunk(1, h1)} },
			fakes: func() *attemptFakes { x := storedBoth(); x.chunks = map[uint32]types.Hash{0: h0}; return x },
			want:  with(recArgs, h0, h1), wantRec: 1, wantChunk: 1},
		{name: "a chunk received in C replaces the stored hash for its index", inC: func() []*nom.AccountBlock { return []*nom.AccountBlock{stdChunk(0, hashN(99))} },
			fakes: storedBoth, want: with(recArgs, hashN(99), h1), wantRec: 1, wantChunk: 1},
		{name: "Start in C with its chunks reads nothing stored", fakes: none,
			inC:  func() []*nom.AccountBlock { return []*nom.AccountBlock{stdStart(2), stdChunk(0, h0), stdChunk(1, h1)} },
			want: with(startArgs, h0, h1)},
		{name: "chunks of the old attempt before a Start are discarded", fakes: none,
			inC: func() []*nom.AccountBlock {
				return []*nom.AccountBlock{stdChunk(0, hashN(90)), stdChunk(1, hashN(91)), stdStart(2), stdChunk(0, h0), stdChunk(1, h1)}
			},
			want: with(startArgs, h0, h1)},
		{name: "an old chunk index above the new count before a Start is discarded", fakes: none,
			inC: func() []*nom.AccountBlock {
				return []*nom.AccountBlock{stdChunk(7, hashN(90)), stdStart(2), stdChunk(0, h0), stdChunk(1, h1)}
			},
			want: with(startArgs, h0, h1)},
		{name: "an old chunk before a Start does not fill the new attempt", fakes: none,
			inC: func() []*nom.AccountBlock {
				return []*nom.AccountBlock{stdChunk(0, hashN(90)), stdStart(2), stdChunk(1, h1)}
			},
			halts: true},
		{name: "a Start in C supersedes the record and its stored chunks", fakes: storedBoth,
			inC:  func() []*nom.AccountBlock { return []*nom.AccountBlock{stdStart(1), stdChunk(0, hashN(80))} },
			want: with(startArgs, hashN(80))},
		{name: "the last Start in C wins", fakes: none,
			inC: func() []*nom.AccountBlock {
				return []*nom.AccountBlock{stdStart(2), stdChunk(0, hashN(90)), mkStart(1, payloadP, types.Hash{0x62}, 3, 4, 1), stdChunk(0, h0)}
			},
			want: with(chunkedAttempt{targetContract: types.Hash{0x62}, plasmaLimit: 3, totalSize: 4}, h0)},
		{name: "sends for another payload or domain are ignored", fakes: storedBoth,
			inC: func() []*nom.AccountBlock {
				return []*nom.AccountBlock{
					mkStart(1, types.Hash{0x99}, targetT, 1, 1, 1), mkChunk(1, types.Hash{0x99}, 0, hashN(71)),
					mkStart(2, payloadP, targetT, 1, 1, 1), mkChunk(2, payloadP, 0, hashN(72)),
				}
			},
			want: with(recArgs, h0, h1), wantRec: 1, wantChunk: 2},
		{name: "no record and no Start halts", fakes: none, inC: func() []*nom.AccountBlock { return nil }, halts: true, wantRec: 1},
		{name: "a chunk index not stored at the previous momentum halts", inC: func() []*nom.AccountBlock { return nil },
			fakes: func() *attemptFakes { x := storedBoth(); x.chunks = map[uint32]types.Hash{0: h0}; return x }, halts: true, wantRec: 1, wantChunk: 2},
		{name: "a Start in C whose chunk 1 is not in C halts", fakes: storedBoth,
			inC:   func() []*nom.AccountBlock { return []*nom.AccountBlock{stdStart(2), stdChunk(0, h0)} },
			halts: true},
		{name: "a chunk index at the Start's count halts with every chunk below it present", fakes: none,
			inC: func() []*nom.AccountBlock {
				return []*nom.AccountBlock{stdStart(2), stdChunk(0, h0), stdChunk(1, h1), stdChunk(2, hashN(3))}
			},
			halts: true},
		{name: "a chunk index at the Start's count halts", fakes: none,
			inC:   func() []*nom.AccountBlock { return []*nom.AccountBlock{stdStart(2), stdChunk(0, h0), stdChunk(2, h1)} },
			halts: true},
		{name: "a chunk index at the record's count halts", fakes: storedBoth,
			inC:   func() []*nom.AccountBlock { return []*nom.AccountBlock{stdChunk(2, hashN(5))} },
			halts: true, wantRec: 1},
		{name: "a record read error is returned unchanged", inC: func() []*nom.AccountBlock { return nil },
			fakes: func() *attemptFakes { return &attemptFakes{recErr: node} }, err: node, wantRec: 1},
		{name: "a chunk read error is returned unchanged", inC: func() []*nom.AccountBlock { return nil },
			fakes: func() *attemptFakes { x := storedBoth(); x.chunkErr = node; return x }, err: node, wantRec: 1, wantChunk: 1},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			fk := tc.fakes()
			inC := tc.inC()
			// Blocks built without a chain take f's sender and a place in it.
			for _, b := range inC {
				if b.Address == (types.Address{}) {
					b.Address = f.Address
				}
			}
			var slim []walkBlock
			for _, b := range inC {
				slim = append(slim, slimBlock(b, 0))
			}
			got, err := attemptAt(500, f, 1, payloadP, slim, fk.prevRecord, fk.prevChunk)
			switch {
			case tc.halts:
				mustHalt(t, tc.name, err)
			case tc.err != nil:
				if err != tc.err {
					t.Fatalf("err = %v, want %v unchanged", err, tc.err)
				}
			case err != nil:
				t.Fatalf("attemptAt: %v", err)
			case !reflect.DeepEqual(got, *tc.want):
				t.Fatalf("attempt = %+v, want %+v", got, *tc.want)
			}
			if fk.recCalls != tc.wantRec || fk.chunkCalls != tc.wantChunk {
				t.Fatalf("prevRecord calls %d, prevChunk calls %d; want %d and %d", fk.recCalls, fk.chunkCalls, tc.wantRec, tc.wantChunk)
			}
		})
	}
}

// accepted is the attempt the find rows search for.
func accepted(h0, h1 types.Hash) chunkedAttempt {
	return chunkedAttempt{targetContract: targetT, plasmaLimit: plasmaL, totalSize: sizeS, chunkHashes: []types.Hash{h0, h1}}
}

// wantRefs checks refs are the Start and chunk sends of chain for a: in
// index order, each the block at the height its ref names, confirmed at 100 + height.
func wantRefs(t *testing.T, chain []*nom.AccountBlock, a chunkedAttempt, refs []ledger.SendRef) {
	t.Helper()
	if len(refs) != 1+len(a.chunkHashes) {
		t.Fatalf("%d refs, want %d: %+v", len(refs), 1+len(a.chunkHashes), refs)
	}
	byHash := map[types.Hash]*nom.AccountBlock{}
	for _, b := range chain {
		byHash[b.Hash] = b
	}
	for i, r := range refs {
		b := byHash[r.Hash]
		if b == nil {
			t.Fatalf("ref %d names %s, which is not in the chain", i, r.Hash)
		}
		if r.Height != 100+b.Height {
			t.Fatalf("ref %d height %d, want %d", i, r.Height, 100+b.Height)
		}
		if i == 0 {
			s, ok := startFor(slimBlock(b, 0), 1, payloadP)
			if !ok || s.TargetContract != a.targetContract || s.PlasmaLimit != a.plasmaLimit || s.TotalSize != a.totalSize || int(s.ChunkCount) != len(a.chunkHashes) {
				t.Fatalf("ref 0 is not a Start with the attempt's arguments: %+v", s)
			}
			continue
		}
		c, ok := chunkFor(slimBlock(b, 0), 1, payloadP)
		if !ok || int(c.ChunkIndex) != i-1 || c.ChunkHash != a.chunkHashes[i-1] {
			t.Fatalf("ref %d is not chunk %d with hash %s: %+v", i, i-1, a.chunkHashes[i-1], c)
		}
	}
}

func TestFindChunkedSends(t *testing.T) {
	h0, h1 := hashN(20), hashN(21)
	a := accepted(h0, h1)
	find := func(p *pager, chain []*nom.AccountBlock) ([]ledger.SendRef, error) {
		f := chain[len(chain)-1]
		return findChunkedSends(500, f, 1, payloadP, a, p.walk(f))
	}

	ok := []struct {
		name  string
		build func() []*nom.AccountBlock
		calls [][2]uint64
	}{
		{"plain", func() []*nom.AccountBlock {
			return linkChain(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP))
		}, [][2]uint64{{1, 3}}},
		{"chunks out of order", func() []*nom.AccountBlock {
			return linkChain(addrA, stdStart(2), stdChunk(1, h1), stdChunk(0, h0), mkFinalize(1, payloadP))
		}, nil},
		{"duplicate chunk with the same hash and a chunk with another hash", func() []*nom.AccountBlock {
			return linkChain(addrA, stdStart(2), stdChunk(0, hashN(90)), stdChunk(0, h0), stdChunk(1, h1), stdChunk(0, h0), stdChunk(0, hashN(91)), mkFinalize(1, payloadP))
		}, nil},
		{"chunk of an expired attempt with the same hash", func() []*nom.AccountBlock {
			return linkChain(addrA, stdChunk(0, h0), stdStart(2), stdChunk(1, h1), mkFinalize(1, payloadP))
		}, nil},
		{"a Start with other arguments is skipped", func() []*nom.AccountBlock {
			return linkChain(addrA,
				stdStart(2), stdChunk(0, h0), stdChunk(1, h1),
				mkStart(1, payloadP, types.Hash{0x63}, plasmaL, sizeS, 2),
				mkStart(1, payloadP, targetT, plasmaL+1, sizeS, 2),
				mkStart(1, payloadP, targetT, plasmaL, sizeS+1, 2),
				mkStart(1, payloadP, targetT, plasmaL, sizeS, 3),
				mkFinalize(1, payloadP))
		}, nil},
		{"a restart's Start with equal arguments is a source", func() []*nom.AccountBlock {
			return linkChain(addrA, stdChunk(0, h0), stdChunk(1, h1), stdStart(2), mkFinalize(1, payloadP))
		}, nil},
		{"sends for another payload, domain or index are skipped", func() []*nom.AccountBlock {
			return linkChain(addrA,
				stdStart(2), stdChunk(0, h0), stdChunk(1, h1),
				mkChunk(1, types.Hash{0x98}, 0, h0), mkChunk(2, payloadP, 1, h1), stdChunk(5, h0),
				mkStart(1, types.Hash{0x98}, targetT, plasmaL, sizeS, 2),
				mkFinalize(1, payloadP))
		}, nil},
		{"an unconfirmed block that is not a source is not an error", func() []*nom.AccountBlock {
			return linkChain(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkOther(), mkFinalize(1, payloadP))
		}, nil},
	}
	for _, tc := range ok {
		t.Run(tc.name, func(t *testing.T) {
			chain := tc.build()
			p := newPager(chain)
			if tc.name == "an unconfirmed block that is not a source is not an error" {
				p.edit = func(from, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
					for i := range out {
						if out[i].Block.Height == 4 {
							out[i].ConfirmedAt = 0
						}
					}
					return out, nil
				}
			}
			refs, err := find(p, chain)
			if err != nil {
				t.Fatalf("findChunkedSends: %v", err)
			}
			wantRefs(t, chain, a, refs)
			if tc.calls != nil && !reflect.DeepEqual(p.rangesOf(addrA), tc.calls) {
				t.Fatalf("page calls %v, want %v", p.rangesOf(addrA), tc.calls)
			}
		})
	}

	t.Run("one page call per 64 blocks of the chain", func(t *testing.T) {
		blocks := []*nom.AccountBlock{stdStart(2), stdChunk(0, h0), stdChunk(1, h1)}
		blocks = append(blocks, repeatOthers(200)...)
		blocks = append(blocks, mkFinalize(1, payloadP))
		chain := linkChain(addrA, blocks...)
		if len(chain) != 204 {
			t.Fatalf("chain has %d blocks, want 204", len(chain))
		}
		p := newPager(chain)
		refs, err := find(p, chain)
		if err != nil {
			t.Fatalf("findChunkedSends: %v", err)
		}
		wantRefs(t, chain, a, refs)
		want := [][2]uint64{{140, 64}, {76, 64}, {12, 64}, {1, 11}}
		if !reflect.DeepEqual(p.rangesOf(addrA), want) {
			t.Fatalf("page calls %v, want %v", p.rangesOf(addrA), want)
		}
	})

	t.Run("the walk stops once it holds every source", func(t *testing.T) {
		blocks := repeatOthers(200)
		blocks = append(blocks, stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP))
		chain := linkChain(addrA, blocks...)
		p := newPager(chain)
		refs, err := find(p, chain)
		if err != nil {
			t.Fatalf("findChunkedSends: %v", err)
		}
		wantRefs(t, chain, a, refs)
		if want := [][2]uint64{{140, 64}}; !reflect.DeepEqual(p.rangesOf(addrA), want) {
			t.Fatalf("page calls %v, want %v", p.rangesOf(addrA), want)
		}
	})

	halts := []struct {
		name  string
		build func() []*nom.AccountBlock
	}{
		{"a chunk's hash never appears", func() []*nom.AccountBlock {
			return linkChain(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, hashN(90)), mkFinalize(1, payloadP))
		}},
		{"no Start with the attempt's arguments", func() []*nom.AccountBlock {
			return linkChain(addrA, mkStart(1, payloadP, targetT, plasmaL, sizeS, 3), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP))
		}},
		{"a chunk is missing from the chain", func() []*nom.AccountBlock {
			return linkChain(addrA, stdStart(2), stdChunk(0, h0), mkFinalize(1, payloadP))
		}},
	}
	for _, tc := range halts {
		t.Run("halts when "+tc.name, func(t *testing.T) {
			chain := tc.build()
			_, err := find(newPager(chain), chain)
			mustHalt(t, tc.name, err)
		})
	}

	plain := []struct {
		name string
		edit func(chain []*nom.AccountBlock) func(from, count uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error)
	}{
		{"block that does not hash to its successor's PreviousHash", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				out[1].Block.Data = append(out[1].Block.Data, 1) // height 2, not the block above F's own
				return out, nil
			}
		}},
		{"page missing its lowest block", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) { return out[1:], nil }
		}},
		{"page of the wrong length", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				return out[:len(out)-1], nil
			}
		}},
		{"nil block", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				out[0].Block = nil
				return out, nil
			}
		}},
		{"nil descendant", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				out[0].Block.DescendantBlocks = append(out[0].Block.DescendantBlocks, nil)
				return out, nil
			}
		}},
		{"source block with ConfirmedAt 0", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				out[1].ConfirmedAt = 0 // the chunk 0 send at height 2
				return out, nil
			}
		}},
		{"Start block with ConfirmedAt 0", func([]*nom.AccountBlock) func(uint64, uint64, []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
			return func(_, _ uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				out[0].ConfirmedAt = 0
				return out, nil
			}
		}},
	}
	for _, tc := range plain {
		t.Run("plain error on "+tc.name, func(t *testing.T) {
			chain := linkChain(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1), mkFinalize(1, payloadP))
			p := newPager(chain)
			p.edit = tc.edit(chain)
			_, err := find(p, chain)
			mustPlain(t, tc.name, err)
		})
	}
}

// momentumFake serves momenta whose content lists blocks, and counts calls.
type momentumFake struct {
	calls   int
	heights map[uint64]int
	listed  map[uint64][]*types.AccountHeader
}

func (m *momentumFake) get(height uint64) (*nom.Momentum, error) {
	m.calls++
	if m.heights == nil {
		m.heights = map[uint64]int{}
	}
	m.heights[height]++
	return &nom.Momentum{Height: height, Content: m.listed[height]}, nil
}

// listAt makes the momentum at 100 + b.Height list b, as the pager confirms it.
func (m *momentumFake) listAt(blocks ...*nom.AccountBlock) {
	if m.listed == nil {
		m.listed = map[uint64][]*types.AccountHeader{}
	}
	for _, b := range blocks {
		h := b.Header()
		m.listed[100+b.Height] = append(m.listed[100+b.Height], &h)
	}
}

func TestCheckListed(t *testing.T) {
	chain := linkChain(addrA, stdStart(1), stdChunk(0, hashN(1)))
	refs := []ledger.SendRef{{Hash: chain[0].Hash, Height: 101}, {Hash: chain[1].Hash, Height: 102}}
	node := errors.New("node unreachable")

	t.Run("listed", func(t *testing.T) {
		m := &momentumFake{}
		m.listAt(chain...)
		if err := checkListed(refs, addrA, m.get); err != nil {
			t.Fatalf("checkListed: %v", err)
		}
	})
	t.Run("not listed", func(t *testing.T) {
		m := &momentumFake{}
		m.listAt(chain[0])
		err := checkListed(refs, addrA, m.get)
		mustPlain(t, "unlisted ref", err)
		if !strings.Contains(err.Error(), "does not list chunk send") {
			t.Fatalf("error %q lacks %q", err, "does not list chunk send")
		}
	})
	t.Run("listed for another address", func(t *testing.T) {
		m := &momentumFake{}
		m.listAt(chain...)
		err := checkListed(refs, addrB, m.get)
		mustPlain(t, "other sender", err)
	})
	t.Run("listed at another height", func(t *testing.T) {
		m := &momentumFake{}
		m.listAt(chain[0])
		m.listed[102] = m.listed[101]
		mustPlain(t, "other height", checkListed(refs, addrA, m.get))
	})
	t.Run("momentum read error is returned unchanged", func(t *testing.T) {
		err := checkListed(refs, addrA, func(uint64) (*nom.Momentum, error) { return nil, node })
		if err != node {
			t.Fatalf("err = %v, want %v", err, node)
		}
	})
}

// sourcesWorld is one momentum C with finalizes from callers A and B,
// and the fakes chunkedSources reads.
type sourcesWorld struct {
	p         *pager
	mom       *momentumFake
	recs      map[types.Address]*definition.ChunkedInputRecord
	stored    map[types.Address]map[uint32]types.Hash
	recCalls  int
	chunkCall int
	received  map[types.Hash]bool
	succeeded map[types.Hash]bool
	sendCalls int
	sendErr   error
}

func (w *sourcesWorld) deps() chunkedDeps {
	return chunkedDeps{
		page: w.p.page,
		prevRecord: func(_ uint32, caller types.Address, _ types.Hash) (*definition.ChunkedInputRecord, bool, error) {
			w.recCalls++
			r := w.recs[caller]
			return r, r != nil, nil
		},
		prevChunk: func(key definition.ChunkedInputChunkKey) (types.Hash, bool, error) {
			w.chunkCall++
			h, ok := w.stored[key.Caller][key.ChunkIndex]
			return h, ok, nil
		},
		momentum: w.mom.get,
	}
}

func (w *sourcesWorld) receive(extraReceives int, blocks ...*nom.AccountBlock) {
	w.received, w.succeeded = map[types.Hash]bool{}, map[types.Hash]bool{}
	for _, b := range blocks {
		w.received[b.Hash], w.succeeded[b.Hash] = true, true
	}
	for i := 0; i < extraReceives; i++ {
		h := types.Hash{0xE0, byte(i), byte(i >> 8)}
		w.received[h], w.succeeded[h] = true, true
	}
}

// receiveBlocks returns one Settlement receive per received hash, in an
// order Settlement could execute them: hashes of no chain first, then
// each chain's received blocks in chain order.
func (w *sourcesWorld) receiveBlocks() []*nom.AccountBlock {
	var order []types.Hash
	inChain := map[types.Hash]bool{}
	var addrs []types.Address
	for addr, chain := range w.p.chains {
		addrs = append(addrs, addr)
		for _, b := range chain {
			inChain[b.Hash] = true
		}
	}
	var extra []types.Hash
	for h, ok := range w.received {
		if ok && !inChain[h] {
			extra = append(extra, h)
		}
	}
	sort.Slice(extra, func(i, j int) bool { return bytes.Compare(extra[i][:], extra[j][:]) < 0 })
	order = append(order, extra...)
	sort.Slice(addrs, func(i, j int) bool { return bytes.Compare(addrs[i][:], addrs[j][:]) < 0 })
	for _, addr := range addrs {
		for _, b := range w.p.chains[addr] {
			if w.received[b.Hash] {
				order = append(order, b.Hash)
			}
		}
	}
	var out []*nom.AccountBlock
	for i, h := range order {
		data := receiveSuccess
		if !w.succeeded[h] {
			data = []byte{0, 0, 0, 0, 0, 0, 0, 2}
		}
		out = append(out, &nom.AccountBlock{
			BlockType:     nom.BlockTypeContractReceive,
			Address:       types.SettlementContract,
			Height:        uint64(i + 1),
			FromBlockHash: h,
			Data:          data,
		})
	}
	return out
}

// sendOf returns the send hashed h: a copy of the chain block with that
// hash, or a send of no chain.
func (w *sourcesWorld) sendOf(h types.Hash) (*nom.AccountBlock, error) {
	w.sendCalls++
	if w.sendErr != nil {
		return nil, w.sendErr
	}
	for _, chain := range w.p.chains {
		for _, b := range chain {
			if b.Hash == h {
				return b.Copy(), nil
			}
		}
	}
	return &nom.AccountBlock{BlockType: nom.BlockTypeUserSend, Address: types.Address{0xEE}, ToAddress: types.SettlementContract, Hash: h, Amount: big.NewInt(0)}, nil
}

// run checks that inCRun over the receives before f's gives the run
// inCSends walks, then runs chunkedSources.
func (w *sourcesWorld) run(t *testing.T, f *nom.AccountBlock) ([]ledger.SendRef, error) {
	t.Helper()
	rs := w.receiveBlocks()
	for i, rb := range rs {
		if rb.FromBlockHash != f.Hash || !bytes.Equal(rb.Data, receiveSuccess) {
			continue
		}
		before := w.sendCalls
		got, err := inCRun(f, 1, payloadP, rs[:i], w.sendOf)
		w.sendCalls = before
		if err != nil {
			t.Fatalf("inCRun: %v", err)
		}
		want, err := inCSends(500, f, 1, payloadP, (&pager{chains: w.p.chains}).walk(f), w.received, w.succeeded)
		if err != nil {
			t.Fatalf("inCSends: %v", err)
		}
		var gotHashes, wantHashes []types.Hash
		for _, b := range got {
			gotHashes = append(gotHashes, b.hash)
		}
		for _, b := range want {
			wantHashes = append(wantHashes, b.hash)
		}
		if !reflect.DeepEqual(gotHashes, wantHashes) {
			t.Fatalf("inCRun = %v, inCSends = %v", gotHashes, wantHashes)
		}
		break
	}
	return chunkedSources(500, f, 1, payloadP, w.received, w.succeeded, w.deps())
}

func TestChunkedSources(t *testing.T) {
	hA0, hA1 := hashN(30), hashN(31)
	hB0, hB1, hB2 := hashN(40), hashN(41), hashN(42)

	// receivedInC: A's Start and chunks and B's Start and chunks sit in C with the finalizes.
	type counts struct {
		pageA, pageB, rec, chunk, mom int
	}
	inCWorld := func(extra int) (*sourcesWorld, counts, []*nom.AccountBlock, []*nom.AccountBlock, []ledger.SendRef, []ledger.SendRef) {
		chA := linkChain(addrA, mkOther(), stdStart(2), stdChunk(0, hA0), stdChunk(1, hA1), mkFinalize(1, payloadP))
		chB := linkChain(addrB, stdStart(3), mkChunk(1, payloadP, 2, hB2), mkChunk(1, payloadP, 0, hB0), mkChunk(1, payloadP, 1, hB1), mkFinalize(1, payloadP))
		w := &sourcesWorld{p: newPager(chA, chB), mom: &momentumFake{}}
		w.receive(extra, chA[1:]...)
		for _, b := range chB {
			w.received[b.Hash], w.succeeded[b.Hash] = true, true
		}
		w.mom.listAt(chA...)
		w.mom.listAt(chB...)
		refsA, err := w.run(t, chA[len(chA)-1])
		if err != nil {
			t.Fatalf("A: %v", err)
		}
		refsB, err := w.run(t, chB[len(chB)-1])
		if err != nil {
			t.Fatalf("B: %v", err)
		}
		c := counts{len(w.p.rangesOf(addrA)), len(w.p.rangesOf(addrB)), w.recCalls, w.chunkCall, w.mom.calls}
		return w, c, chA, chB, refsA, refsB
	}

	t.Run("two finalizes with their Starts and chunks received in C", func(t *testing.T) {
		_, c, chA, chB, refsA, refsB := inCWorld(0)
		wantRefs(t, chA, accepted(hA0, hA1), refsA)
		wantRefs(t, chB, chunkedAttempt{targetContract: targetT, plasmaLimit: plasmaL, totalSize: sizeS, chunkHashes: []types.Hash{hB0, hB1, hB2}}, refsB)
		if want := (counts{pageA: 1, pageB: 1, mom: 3 + 4}); c != want {
			t.Fatalf("calls = %+v, want %+v", c, want)
		}
	})

	t.Run("no call count depends on the other receives in C", func(t *testing.T) {
		_, none, _, _, _, _ := inCWorld(0)
		_, many, _, _, _, _ := inCWorld(50)
		if none != many {
			t.Fatalf("calls with 50 other receives %+v differ from calls with none %+v", many, none)
		}
	})

	t.Run("records at the previous momentum for both", func(t *testing.T) {
		chA := linkChain(addrA, stdStart(2), stdChunk(0, hA0), stdChunk(1, hA1), mkFinalize(1, payloadP))
		chB := linkChain(addrB, stdStart(3), stdChunk(0, hB0), stdChunk(1, hB1), stdChunk(2, hB2), mkFinalize(1, payloadP))
		w := &sourcesWorld{
			p: newPager(chA, chB), mom: &momentumFake{},
			recs: map[types.Address]*definition.ChunkedInputRecord{
				addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 2, StartHeight: 7},
				addrB: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 3, StartHeight: 8},
			},
			stored: map[types.Address]map[uint32]types.Hash{
				addrA: {0: hA0, 1: hA1},
				addrB: {0: hB0, 1: hB1, 2: hB2},
			},
		}
		w.receive(50, chA[3], chB[4])
		w.mom.listAt(chA...)
		w.mom.listAt(chB...)
		refsA, err := w.run(t, chA[3])
		if err != nil {
			t.Fatalf("A: %v", err)
		}
		refsB, err := w.run(t, chB[4])
		if err != nil {
			t.Fatalf("B: %v", err)
		}
		wantRefs(t, chA, accepted(hA0, hA1), refsA)
		wantRefs(t, chB, chunkedAttempt{targetContract: targetT, plasmaLimit: plasmaL, totalSize: sizeS, chunkHashes: []types.Hash{hB0, hB1, hB2}}, refsB)
		if w.recCalls != 2 || w.chunkCall != 5 {
			t.Fatalf("prevRecord calls %d, prevChunk calls %d; want 2 and 5", w.recCalls, w.chunkCall)
		}
		if len(w.p.rangesOf(addrA)) != 1 || len(w.p.rangesOf(addrB)) != 1 {
			t.Fatalf("page calls %v, want one per finalize", w.p.calls)
		}
	})

	t.Run("a chunk received in C that failed does not select the bytes", func(t *testing.T) {
		stored := hashN(50)
		forged := hashN(51)
		chain := linkChain(addrA, stdStart(1), stdChunk(0, stored), stdChunk(0, forged), mkFinalize(1, payloadP))
		w := &sourcesWorld{
			p: newPager(chain), mom: &momentumFake{},
			recs:   map[types.Address]*definition.ChunkedInputRecord{addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 1, StartHeight: 7}},
			stored: map[types.Address]map[uint32]types.Hash{addrA: {0: stored}},
		}
		w.receive(0, chain[3])
		w.received[chain[2].Hash] = true // received in C, receive failed
		w.mom.listAt(chain...)
		refs, err := w.run(t, chain[3])
		if err != nil {
			t.Fatalf("chunkedSources: %v", err)
		}
		wantRefs(t, chain, chunkedAttempt{targetContract: targetT, plasmaLimit: plasmaL, totalSize: sizeS, chunkHashes: []types.Hash{stored}}, refs)
		if refs[1].Hash != chain[1].Hash {
			t.Fatalf("chunk ref %s, want the send with the stored hash %s", refs[1].Hash, chain[1].Hash)
		}
	})

	t.Run("a chunk send with another hash newer than the accepted one is not selected", func(t *testing.T) {
		stored, other := hashN(52), hashN(53)
		chain := linkChain(addrA, stdStart(1), stdChunk(0, stored), stdChunk(0, other), mkFinalize(1, payloadP))
		w := &sourcesWorld{
			p: newPager(chain), mom: &momentumFake{},
			recs:   map[types.Address]*definition.ChunkedInputRecord{addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 1, StartHeight: 7}},
			stored: map[types.Address]map[uint32]types.Hash{addrA: {0: stored}},
		}
		w.receive(0, chain[3]) // the chunk with the other hash was received in an earlier momentum
		w.received[chain[2].Hash] = false
		w.mom.listAt(chain...)
		refs, err := w.run(t, chain[3])
		if err != nil {
			t.Fatalf("chunkedSources: %v", err)
		}
		if refs[1].Hash != chain[1].Hash {
			t.Fatalf("chunk ref %s, want the send with the stored hash %s", refs[1].Hash, chain[1].Hash)
		}
	})

	t.Run("a failed Start in C does not supersede the record", func(t *testing.T) {
		hs := hashN(54)
		chain := linkChain(addrA, stdStart(1), stdChunk(0, hs), mkStart(1, payloadP, types.Hash{0x64}, 1, 1, 1), mkFinalize(1, payloadP))
		w := &sourcesWorld{
			p: newPager(chain), mom: &momentumFake{},
			recs:   map[types.Address]*definition.ChunkedInputRecord{addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 1, StartHeight: 7}},
			stored: map[types.Address]map[uint32]types.Hash{addrA: {0: hs}},
		}
		w.receive(0, chain[3])
		w.received[chain[2].Hash] = true
		w.mom.listAt(chain...)
		refs, err := w.run(t, chain[3])
		if err != nil {
			t.Fatalf("chunkedSources: %v", err)
		}
		wantRefs(t, chain, chunkedAttempt{targetContract: targetT, plasmaLimit: plasmaL, totalSize: sizeS, chunkHashes: []types.Hash{hs}}, refs)
		if w.recCalls != 1 {
			t.Fatalf("prevRecord calls %d, want 1", w.recCalls)
		}
	})

	t.Run("a successful Start in C supersedes the record", func(t *testing.T) {
		stale, fresh := hashN(55), hashN(56)
		chain := linkChain(addrA, stdStart(1), stdChunk(0, stale), stdStart(1), stdChunk(0, fresh), mkFinalize(1, payloadP))
		w := &sourcesWorld{
			p: newPager(chain), mom: &momentumFake{},
			recs:   map[types.Address]*definition.ChunkedInputRecord{addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 1, StartHeight: 7}},
			stored: map[types.Address]map[uint32]types.Hash{addrA: {0: stale}},
		}
		w.receive(0, chain[2], chain[3], chain[4])
		w.mom.listAt(chain...)
		refs, err := w.run(t, chain[4])
		if err != nil {
			t.Fatalf("chunkedSources: %v", err)
		}
		if refs[0].Hash != chain[2].Hash || refs[1].Hash != chain[3].Hash {
			t.Fatalf("refs %+v, want the Start at %s and chunk at %s", refs, chain[2].Hash, chain[3].Hash)
		}
		if w.recCalls != 0 || w.chunkCall != 0 {
			t.Fatalf("prevRecord calls %d, prevChunk calls %d; want none", w.recCalls, w.chunkCall)
		}
	})

	t.Run("two successful Starts in C", func(t *testing.T) {
		stale, fresh := hashN(55), hashN(56)
		chain := linkChain(addrA, stdStart(1), stdChunk(0, stale), stdStart(1), stdChunk(0, fresh), mkFinalize(1, payloadP))
		w := &sourcesWorld{
			p: newPager(chain), mom: &momentumFake{},
			recs:   map[types.Address]*definition.ChunkedInputRecord{addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 1, StartHeight: 7}},
			stored: map[types.Address]map[uint32]types.Hash{addrA: {0: stale}},
		}
		w.receive(0, chain...)
		w.mom.listAt(chain...)
		refs, err := w.run(t, chain[4])
		if err != nil {
			t.Fatalf("chunkedSources: %v", err)
		}
		if refs[0].Hash != chain[2].Hash || refs[1].Hash != chain[3].Hash {
			t.Fatalf("refs %+v, want the Start at %s and chunk at %s", refs, chain[2].Hash, chain[3].Hash)
		}
		if w.recCalls != 0 || w.chunkCall != 0 {
			t.Fatalf("prevRecord calls %d, prevChunk calls %d; want none", w.recCalls, w.chunkCall)
		}
	})

	t.Run("a ref whose momentum does not list it is a plain error", func(t *testing.T) {
		chain := linkChain(addrA, stdStart(1), stdChunk(0, hashN(57)), mkFinalize(1, payloadP))
		w := &sourcesWorld{p: newPager(chain), mom: &momentumFake{}}
		w.receive(0, chain...)
		w.mom.listAt(chain[0]) // the chunk's momentum lists nothing
		_, err := w.run(t, chain[2])
		mustPlain(t, "unlisted ref", err)
		if !strings.Contains(err.Error(), "does not list chunk send") {
			t.Fatalf("error %q lacks %q", err, "does not list chunk send")
		}
	})

	t.Run("a finalize that is not a successful receive halts before any node read", func(t *testing.T) {
		chain := linkChain(addrA, stdStart(1), stdChunk(0, hashN(58)), mkFinalize(1, payloadP))
		w := &sourcesWorld{p: newPager(chain), mom: &momentumFake{}}
		w.receive(0, chain[0], chain[1])
		_, err := w.run(t, chain[2])
		mustHalt(t, "finalize not received", err)
		if len(w.p.calls) != 0 || w.mom.calls != 0 {
			t.Fatalf("%d page calls and %d momentum calls before the halt, want none", len(w.p.calls), w.mom.calls)
		}
	})

	t.Run("a halt from the attempt is not reached by the search", func(t *testing.T) {
		chain := linkChain(addrA, stdStart(1), stdChunk(0, hashN(59)), mkFinalize(1, payloadP))
		w := &sourcesWorld{p: newPager(chain), mom: &momentumFake{}}
		w.receive(0, chain[2]) // no record, no Start in C
		_, err := w.run(t, chain[2])
		mustHalt(t, "no record", err)
		if w.mom.calls != 0 {
			t.Fatalf("%d momentum calls, want none", w.mom.calls)
		}
	})
}

func TestFinalizeArgsOf(t *testing.T) {
	hA0, hA1 := hashN(60), hashN(61)
	both := make([]byte, 0, 64)
	both = append(append(both, hA0[:]...), hA1[:]...)
	wantArgs := codec.ChunkedInputFinalizeArgs{TargetContract: targetT, PlasmaLimit: plasmaL, PayloadHash: payloadP, TotalSize: sizeS, ChunksHash: types.NewHash(both)}
	newChain := func(extra ...*nom.AccountBlock) []*nom.AccountBlock {
		return linkChain(addrA, append([]*nom.AccountBlock{stdStart(2), stdChunk(0, hA0), stdChunk(1, hA1), mkFinalize(1, payloadP)}, extra...)...)
	}
	call := func(w *sourcesWorld, f *nom.AccountBlock, domainID uint32) (codec.ChunkedInputFinalizeArgs, bool, error) {
		args, admitted, err := finalizeArgsOf(context.Background(), 500, f, domainID, w.receiveBlocks(), w.sendOf, w.deps())
		if n := len(w.p.calls); n != 0 {
			t.Fatalf("%d account chain page calls, want none", n)
		}
		return args, admitted, err
	}
	newWorld := func(chain []*nom.AccountBlock) *sourcesWorld {
		return &sourcesWorld{p: newPager(chain), mom: &momentumFake{}}
	}

	t.Run("attempt received with the finalize", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.receive(3, chain...)
		args, admitted, err := call(w, chain[3], 1)
		if err != nil || !admitted || args != wantArgs {
			t.Fatalf("args %+v, admitted %v, err %v; want %+v, true, nil", args, admitted, err, wantArgs)
		}
		if w.recCalls != 0 || w.sendCalls != 6 {
			t.Fatalf("prevRecord calls %d, send reads %d; want 0 and 6", w.recCalls, w.sendCalls)
		}
		got, err := codec.Input{SourceAccountBlockHash: chain[3].Hash, Args: args}.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatal(err)
		}
		rec := &definition.ChunkedInputRecord{
			ChunkedInputRecordKey: definition.ChunkedInputRecordKey{DomainId: 1, Caller: addrA, PayloadHash: payloadP},
			TargetContract:        targetT, PlasmaLimit: plasmaL, TotalSize: sizeS,
		}
		if want := rec.InputEncoding(chain[3].Hash, types.NewHash(both)); !bytes.Equal(got, want) {
			t.Fatalf("encoding %x, Settlement's encoding %x", got, want)
		}
	})
	t.Run("attempt from the record at the previous momentum", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.recs = map[types.Address]*definition.ChunkedInputRecord{addrA: {TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 2, StartHeight: 7}}
		w.stored = map[types.Address]map[uint32]types.Hash{addrA: {0: hA0, 1: hA1}}
		w.receive(0, chain[3])
		args, admitted, err := call(w, chain[3], 1)
		if err != nil || !admitted || args != wantArgs {
			t.Fatalf("args %+v, admitted %v, err %v; want %+v, true, nil", args, admitted, err, wantArgs)
		}
		if w.recCalls != 1 || w.chunkCall != 2 || w.sendCalls != 0 {
			t.Fatalf("prevRecord calls %d, prevChunk calls %d, send reads %d; want 1, 2 and 0", w.recCalls, w.chunkCall, w.sendCalls)
		}
	})
	t.Run("a Start received after the finalize is not in its attempt", func(t *testing.T) {
		chain := newChain(mkStart(1, payloadP, types.Hash{0x64}, 1, 1, 1))
		w := newWorld(chain)
		w.receive(0, chain...)
		args, admitted, err := call(w, chain[3], 1)
		if err != nil || !admitted || args != wantArgs {
			t.Fatalf("args %+v, admitted %v, err %v; want %+v, true, nil", args, admitted, err, wantArgs)
		}
		if w.sendCalls != 3 {
			t.Fatalf("send reads %d, want 3", w.sendCalls)
		}
	})
	t.Run("a failed receive is not admitted", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.receive(0, chain[:3]...)
		w.received[chain[3].Hash] = true
		args, admitted, err := call(w, chain[3], 1)
		if err != nil || admitted || args != (codec.ChunkedInputFinalizeArgs{}) {
			t.Fatalf("args %+v, admitted %v, err %v; want zero, false, nil", args, admitted, err)
		}
		if w.sendCalls != 0 || w.recCalls != 0 {
			t.Fatalf("send reads %d, prevRecord calls %d; want none", w.sendCalls, w.recCalls)
		}
	})
	t.Run("a finalize the momentum did not receive", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.receive(0, chain[:3]...)
		_, admitted, err := call(w, chain[3], 1)
		mustPlain(t, "unreceived finalize", err)
		if admitted || !strings.Contains(err.Error(), "holds no Settlement receive of send") {
			t.Fatalf("admitted %v, err %v; want false and the no receive error", admitted, err)
		}
		if w.sendCalls != 0 {
			t.Fatalf("send reads %d, want none", w.sendCalls)
		}
	})
	t.Run("a finalize of another domain", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.receive(0, chain...)
		_, _, err := call(w, chain[3], 2)
		mustPlain(t, "another domain", err)
		if !strings.Contains(err.Error(), "does not call ChunkedInputFinalize for domain 2") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a halt from the attempt", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.receive(0, chain[3])
		_, _, err := call(w, chain[3], 1)
		mustHalt(t, "no record", err)
	})
	t.Run("a send read error is returned unchanged", func(t *testing.T) {
		chain := newChain()
		w := newWorld(chain)
		w.receive(0, chain...)
		w.sendErr = errors.New("boom")
		_, _, err := call(w, chain[3], 1)
		if err != w.sendErr {
			t.Fatalf("err = %v, want %v", err, w.sendErr)
		}
	})
}

// A momentum without a Settlement receive of the finalize is a plain
// error, with the receive status unread.
func TestFinalizeArgsReadsTheReceiveMomentum(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	f := linkChain(addrA, mkFinalize(fx.DomainID, payloadP))[0]
	_, admitted, err := r.FinalizeArgs(context.Background(), fx.DomainID, f, fx.Assignment.ReceiveHeight)
	mustPlain(t, "momentum without the receive", err)
	if admitted || !strings.Contains(err.Error(), "holds no Settlement receive of send") {
		t.Fatalf("admitted %v, err %v; want false and the no receive error", admitted, err)
	}
}

// A node that lists a send in the send momentum's content but omits,
// alters or corrupts its block gives a plain error for any entry.
func TestAssignmentSendBlockFaults(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	c0 := fx.Expected.DomainInputCounter
	send := fx.Assignment.Entries[0].SourceAccountBlockHash

	for _, tc := range []struct {
		name string
		want string
		edit func(dm *nom.DetailedMomentum)
	}{
		{"block omitted", "did not return send", func(dm *nom.DetailedMomentum) {
			var kept []*nom.AccountBlock
			for _, b := range dm.AccountBlocks {
				if b.Hash != send {
					kept = append(kept, b)
				}
			}
			dm.AccountBlocks = kept
		}},
		{"block altered", "content hashes to", func(dm *nom.DetailedMomentum) {
			for _, b := range dm.AccountBlocks {
				if b.Hash == send {
					b.Data = append(b.Data, 0xFF)
				}
			}
		}},
		{"block with a nil descendant", "descendant block at index 0 is null", func(dm *nom.DetailedMomentum) {
			for _, b := range dm.AccountBlocks {
				if b.Hash == send {
					b.DescendantBlocks = append(b.DescendantBlocks, nil)
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, r := newAssignmentReader(t, fx)
			dm := fx.DetailedMomentum(t, fx.Assignment.SendHeight)
			before := len(dm.AccountBlocks)
			tc.edit(dm)
			if tc.name == "block omitted" && len(dm.AccountBlocks) == before {
				t.Fatalf("send momentum lacks block %s", send)
			}
			srv.SetMomentum(dm)
			_, err := r.Assignment(fx.DomainID, rh, hashOf(t, fx, rh), c0)
			mustPlain(t, tc.name, err)
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q lacks %q", err, tc.want)
			}
		})
	}
}

// A node-supplied Hash that differs from the content hash, or from the
// hash the block above names, is rejected.
func TestChainWalkRejectsForgedHash(t *testing.T) {
	build := func() ([]*nom.AccountBlock, *nom.AccountBlock) {
		s, c0, f := stdStart(1), stdChunk(0, hashN(20)), mkFinalize(1, payloadP)
		ch := linkChain(addrA, s, c0, f)
		return ch, f
	}
	for _, tc := range []struct {
		name string
		edit func(b *nom.AccountBlock)
	}{
		{"claimed Hash differs from the content hash", func(b *nom.AccountBlock) { b.Hash = hashN(77) }},
		{"contents changed under the claimed Hash", func(b *nom.AccountBlock) { b.Data = append([]byte{}, b.Data...); b.Data[len(b.Data)-1] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch, f := build()
			p := newPager(ch)
			p.edit = func(from, count uint64, out []znnd.ConfirmedBlock) ([]znnd.ConfirmedBlock, error) {
				for _, cb := range out {
					if cb.Block.Height == 2 {
						tc.edit(cb.Block)
					}
				}
				return out, nil
			}
			w := p.walk(f)
			_, _, err := w.at(0)
			if err == nil {
				_, _, err = w.at(1)
			}
			mustPlain(t, tc.name, err)
			if !strings.Contains(err.Error(), "does not link") {
				t.Fatalf("error %q lacks %q", err, "does not link")
			}
		})
	}
}

// Two finalizes of one sender share the blocks the first walk read.
func TestChainWalkShared(t *testing.T) {
	blocks := repeatOthers(10)
	f1, f2 := mkFinalize(1, payloadP), mkFinalize(1, hashN(5))
	blocks = append(blocks, f1)
	blocks = append(blocks, repeatOthers(3)...)
	blocks = append(blocks, f2)
	ch := linkChain(addrA, blocks...)
	p := newPager(ch)
	shared := map[uint64]walkBlock{}
	pg := func(from, count uint64) ([]znnd.ConfirmedBlock, error) { return p.page(addrA, from, count) }
	for _, f := range []*nom.AccountBlock{f2, f1} {
		w := newChainWalk(f, pg, shared)
		for i := 0; ; i++ {
			_, ok, err := w.at(i)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
		}
	}
	if len(p.calls) != 1 {
		t.Fatalf("%d page calls %v, want 1", len(p.calls), p.calls)
	}
}

// A bind whose context has ended makes no further node read: each read
// checks the context first.
func TestFinalizeArgsOfStopsWhenContextEnds(t *testing.T) {
	hA0, hA1 := hashN(60), hashN(61)
	chain := linkChain(addrA, stdStart(2), stdChunk(0, hA0), stdChunk(1, hA1), mkFinalize(1, payloadP))
	record := &definition.ChunkedInputRecord{TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: 2, StartHeight: 7}
	world := func(withRecord bool) *sourcesWorld {
		w := &sourcesWorld{p: newPager(chain), mom: &momentumFake{}}
		if withRecord {
			w.recs = map[types.Address]*definition.ChunkedInputRecord{addrA: record}
			w.stored = map[types.Address]map[uint32]types.Hash{addrA: {0: hA0, 1: hA1}}
			w.receive(0, chain[3])
		} else {
			w.receive(3, chain...)
		}
		return w
	}

	t.Run("between the sends of the receives before the finalize", func(t *testing.T) {
		w := world(false)
		ctx, cancel := context.WithCancel(context.Background())
		reads := 0
		send := func(h types.Hash) (*nom.AccountBlock, error) {
			reads++
			cancel()
			return w.sendOf(h)
		}
		_, _, err := finalizeArgsOf(ctx, 500, chain[3], 1, w.receiveBlocks(), send, w.deps())
		if !errors.Is(err, context.Canceled) || errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("err = %v, want a plain context.Canceled", err)
		}
		if reads != 1 {
			t.Fatalf("send reads = %d, want 1", reads)
		}
	})
	t.Run("before the record read", func(t *testing.T) {
		w := world(true)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _, err := finalizeArgsOf(ctx, 500, chain[3], 1, w.receiveBlocks(), w.sendOf, w.deps())
		if !errors.Is(err, context.Canceled) || w.recCalls != 0 {
			t.Fatalf("err = %v, record reads = %d; want context.Canceled and 0", err, w.recCalls)
		}
	})
	t.Run("before the chunk reads", func(t *testing.T) {
		w := world(true)
		ctx, cancel := context.WithCancel(context.Background())
		d := w.deps()
		read := d.prevRecord
		d.prevRecord = func(domainID uint32, caller types.Address, payloadHash types.Hash) (*definition.ChunkedInputRecord, bool, error) {
			defer cancel()
			return read(domainID, caller, payloadHash)
		}
		_, _, err := finalizeArgsOf(ctx, 500, chain[3], 1, w.receiveBlocks(), w.sendOf, d)
		if !errors.Is(err, context.Canceled) || w.recCalls != 1 || w.chunkCall != 0 {
			t.Fatalf("err = %v, record reads = %d, chunk reads = %d; want context.Canceled, 1 and 0", err, w.recCalls, w.chunkCall)
		}
	})
}

// attemptAt refuses a chunk count above Settlement's maximum before it
// sizes an allocation, from a Start and from a record alike.
func TestAttemptAtRefusesAChunkCountAboveTheMaximum(t *testing.T) {
	f := linkChain(addrA, mkFinalize(1, payloadP))[0]
	over := maxChunkCount + 1
	if want := uint32(69); maxChunkCount != want {
		t.Fatalf("maxChunkCount = %d, want %d (1 MiB in 15 KiB chunks, rounded up)", maxChunkCount, want)
	}
	check := func(t *testing.T, err error) {
		t.Helper()
		mustHaltWith(t, "attemptAt", err, "exceeds Settlement's maximum")
	}
	t.Run("from a Start", func(t *testing.T) {
		start := stdStart(over)
		start.Address = f.Address
		_, err := attemptAt(500, f, 1, payloadP, []walkBlock{slimBlock(start, 0)}, (&attemptFakes{}).prevRecord, (&attemptFakes{}).prevChunk)
		check(t, err)
	})
	t.Run("from a record", func(t *testing.T) {
		fk := &attemptFakes{rec: storedRecord(over)}
		_, err := attemptAt(500, f, 1, payloadP, nil, fk.prevRecord, fk.prevChunk)
		check(t, err)
		if fk.chunkCalls != 0 {
			t.Fatalf("chunk reads = %d, want 0", fk.chunkCalls)
		}
	})
	t.Run("the maximum is allowed", func(t *testing.T) {
		fk := &attemptFakes{rec: storedRecord(maxChunkCount), startHeight: 50, chunks: map[uint32]types.Hash{}}
		for i := uint32(0); i < maxChunkCount; i++ {
			fk.chunks[i] = hashN(byte(i) + 1)
		}
		a, err := attemptAt(500, f, 1, payloadP, nil, fk.prevRecord, fk.prevChunk)
		if err != nil || len(a.chunkHashes) != int(maxChunkCount) {
			t.Fatalf("attempt of %d hashes, err %v; want %d and nil", len(a.chunkHashes), err, maxChunkCount)
		}
	})
}
