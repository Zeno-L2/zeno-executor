package settlement

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/db"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

// e2eSender is a caller whose chain ends in a ChunkedInputFinalize that
// takes the place of one of the fixture's admitted sends.
type e2eSender struct {
	chain     []*nom.AccountBlock   // the caller's account chain, the finalize last
	inC       []*nom.AccountBlock   // sends of the chain Settlement received successfully in C
	failedInC []*nom.AccountBlock   // sends of the chain Settlement received in C and failed
	confirmAt map[types.Hash]uint64 // overrides the height the node confirms a chain block at
}

func (s e2eSender) finalize() *nom.AccountBlock { return s.chain[len(s.chain)-1] }

// rpcCounts counts the requests a node proxy forwards, by method.
type rpcCounts struct {
	mu sync.Mutex
	by map[string]int
}

func (c *rpcCounts) add(method string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.by == nil {
		c.by = map[string]int{}
	}
	c.by[method]++
}

func (c *rpcCounts) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]int{}
	for k, v := range c.by {
		out[k] = v
	}
	return out
}

const (
	pagesMethod = "ledger.getAccountBlocksByHeight"
	proofMethod = "ledger.getProof"
)

// withDetail encodes b as the node returns it, confirmed by the momentum at height.
func withDetail(t *testing.T, b *nom.AccountBlock, height uint64) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatalf("encode block: %v", err)
	}
	return append(raw[:len(raw)-1:len(raw)-1], []byte(fmt.Sprintf(`,"confirmationDetail":{"momentumHeight":%d}}`, height))...)
}

// receiveBlock is a Settlement contract receive of send with the given status.
func receiveBlock(send types.Hash, height uint64, status []byte) *nom.AccountBlock {
	b := &nom.AccountBlock{
		BlockType: nom.BlockTypeContractReceive, Address: types.SettlementContract, Height: height,
		FromBlockHash: send, Data: status, Amount: big.NewInt(0),
	}
	b.Hash = b.ComputeHash()
	return b
}

var receiveFailure = []byte{0, 0, 0, 0, 0, 0, 0, 2}

// chunkedNode is a node proxy over the momenta newChunkedNode builds,
// and a Reader over it.
type chunkedNode struct {
	fx     *znndtest.Fixture
	r      *Reader
	srv    *znndtest.Server
	rm     *nom.DetailedMomentum
	counts *rpcCounts
}

// newChunkedNode replaces the fixture's admitted sends, in entry order,
// with the senders' finalizes, makes Settlement receive the senders'
// other sends in the receive momentum, adds noise further successful
// receives, and serves them through a counting node proxy.
func newChunkedNode(t *testing.T, senders []e2eSender, noise int, prev ...storedAttempt) chunkedNode {
	t.Helper()
	fx := znndtest.Load(t)
	rh, sh := fx.Assignment.ReceiveHeight, fx.Assignment.SendHeight
	if len(senders) > len(fx.Assignment.Entries) {
		t.Fatalf("%d senders for %d entries", len(senders), len(fx.Assignment.Entries))
	}

	sm := fx.DetailedMomentum(t, sh)
	rm := fx.DetailedMomentum(t, rh)
	replaced := map[types.Hash]types.Hash{} // old send -> finalize
	swapHeader := func(m *nom.Momentum, old, new types.AccountHeader) {
		for i, h := range m.Content {
			if *h == old {
				nh := new
				m.Content[i] = &nh
				return
			}
		}
		t.Fatalf("momentum %d does not list %s", m.Height, old.Hash)
	}

	// The send momentum lists and holds every block of every sender chain.
	for i, s := range senders {
		old := fx.Assignment.Entries[i].SourceAccountBlockHash
		var oldBlock *nom.AccountBlock
		for j, b := range sm.AccountBlocks {
			if b.Hash == old {
				oldBlock = b
				sm.AccountBlocks = append(sm.AccountBlocks[:j:j], sm.AccountBlocks[j+1:]...)
				break
			}
		}
		if oldBlock == nil {
			t.Fatalf("send momentum lacks %s", old)
		}
		replaced[old] = s.finalize().Hash
		swapHeader(sm.Momentum, oldBlock.Header(), s.finalize().Header())
		sm.AccountBlocks = append(sm.AccountBlocks, s.finalize())
		for _, b := range s.chain[:len(s.chain)-1] {
			h := b.Header()
			sm.Momentum.Content = append(sm.Momentum.Content, &h)
			sm.AccountBlocks = append(sm.AccountBlocks, b)
		}
	}

	// The send momentum is the receive momentum's parent: its state holds the stored
	// attempts, and the proofs at its height come from a tree of its own.
	prevValues := map[string][]byte{string(settlementRaw([]byte("dummy"))): {1}}
	var prevAbsent [][]byte
	for _, a := range prev {
		for k, v := range a.values {
			prevValues[k] = v
		}
		prevAbsent = append(prevAbsent, a.absent...)
	}
	prevProofs, prevRoot := serveTree(fx, sh, prevValues, prevAbsent)
	sm.Momentum.StateRoot = prevRoot
	sm.Momentum.Hash = sm.Momentum.ComputeHash()

	// The receive momentum receives the finalizes in place of the old sends, and the
	// senders' other sends.
	nextHeight := uint64(100)
	addReceive := func(send types.Hash, status []byte) {
		b := receiveBlock(send, nextHeight, status)
		nextHeight++
		h := b.Header()
		rm.Momentum.Content = append(rm.Momentum.Content, &h)
		rm.AccountBlocks = append(rm.AccountBlocks, b)
	}
	for _, s := range senders {
		for _, b := range s.inC {
			addReceive(b.Hash, receiveSuccess)
		}
		for _, b := range s.failedInC {
			addReceive(b.Hash, receiveFailure)
		}
	}
	for _, b := range rm.AccountBlocks {
		fin, ok := replaced[b.FromBlockHash]
		if b.BlockType != nom.BlockTypeContractReceive || !ok {
			continue
		}
		oldH := b.Header()
		b.FromBlockHash = fin
		b.Height = nextHeight
		nextHeight++
		b.Hash = b.ComputeHash()
		swapHeader(rm.Momentum, oldH, b.Header())
	}
	for i := 0; i < noise; i++ {
		addReceive(types.Hash{0xEE, byte(i), byte(i >> 8)}, receiveSuccess)
	}

	// The proven state names the finalizes in the ordinal records.
	var all []znndtest.FixtureProof
	for _, p := range fx.Proofs {
		if p.Height != rh {
			continue
		}
		for i := range senders {
			e := fx.Assignment.Entries[i]
			key := append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), definition.DomainInputOrdinalKey(fx.DomainID, e.Ordinal)...)
			if bytes.Equal(p.Key, key) {
				rec := fx.OrdinalRecord(t, rh, fx.DomainID, e.Ordinal)
				p.Result.Value = definition.ABISettlement.PackVariablePanic(definition.DomainInputOrdinalVariableName,
					rec.GlobalInputIndex, senders[i].finalize().Hash, rec.InputChainValueAfter)
			}
		}
		all = append(all, p)
	}
	pathOf := func(key []byte) trie.Path { return trie.Path(types.NewHash(key)) }
	tree := trie.NewCompactTree()
	for _, p := range all {
		if len(p.Result.Value) > 0 {
			tree.Insert(pathOf(p.Key), p.Result.Value)
		}
	}
	root := tree.Root()
	synth := *fx
	synth.Proofs = nil
	for _, p := range all {
		_, value, proof := tree.ProveByPath(pathOf(p.Key))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{Height: rh, Key: p.Key, Result: znndtest.Proof{Value: value, Proof: proof, Root: root}})
	}
	synth.Proofs = append(synth.Proofs, prevProofs.Proofs...)
	rm.Momentum.StateRoot = root
	rm.Momentum.PreviousHash = sm.Momentum.Hash
	rm.Momentum.Hash = rm.Momentum.ComputeHash()

	// The node confirms the finalizes at the send height.
	synth.AccountBlocks = append([]json.RawMessage(nil), fx.AccountBlocks...)
	for _, s := range senders {
		synth.AccountBlocks = append(synth.AccountBlocks, withDetail(t, s.finalize(), sh))
		for _, b := range s.chain[:len(s.chain)-1] {
			at := sh
			if o, ok := s.confirmAt[b.Hash]; ok {
				at = o
			}
			synth.AccountBlocks = append(synth.AccountBlocks, withDetail(t, b, at))
		}
	}

	srv := znndtest.NewServer(t, &synth, rh+10)
	srv.SetMomentum(sm)
	srv.SetMomentum(rm)

	chains := map[types.Address][]*nom.AccountBlock{}
	confirmAt := map[types.Hash]uint64{}
	for _, s := range senders {
		chains[s.finalize().Address] = s.chain
		for h, at := range s.confirmAt {
			confirmAt[h] = at
		}
	}
	counts := &rpcCounts{}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			ID     json.RawMessage   `json:"id"`
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		counts.add(req.Method)
		w.Header().Set("Content-Type", "application/json")
		if req.Method != pagesMethod {
			resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(w, resp.Body)
			return
		}
		var addr types.Address
		var from, count uint64
		if len(req.Params) != 3 || json.Unmarshal(req.Params[0], &addr) != nil || json.Unmarshal(req.Params[1], &from) != nil || json.Unmarshal(req.Params[2], &count) != nil {
			http.Error(w, "bad params", http.StatusBadRequest)
			return
		}
		chain := chains[addr]
		var list []json.RawMessage
		for h := from; h < from+count && h <= uint64(len(chain)); h++ {
			at := sh
			if o, ok := confirmAt[chain[h-1].Hash]; ok {
				at = o
			}
			list = append(list, withDetail(t, chain[h-1], at))
		}
		result, _ := json.Marshal(map[string]any{"list": list, "count": len(chain)})
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, req.ID, result)
	}))
	t.Cleanup(proxy.Close)

	return chunkedNode{fx: fx, r: NewReader(znnd.NewClient(proxy.URL)), srv: srv, rm: rm, counts: counts}
}

// runChunkedAssignment runs Assignment over newChunkedNode's node. It
// returns the entries and the proxy's request counts.
func runChunkedAssignment(t *testing.T, senders []e2eSender, noise int, prev ...storedAttempt) ([]ledger.AssignmentEntry, error, map[string]int) {
	t.Helper()
	n := newChunkedNode(t, senders, noise, prev...)
	got, err := n.r.Assignment(n.fx.DomainID, n.rm.Momentum.Height, n.rm.Momentum.Hash, n.fx.Expected.DomainInputCounter)
	return got, err, n.counts.snapshot()
}

// storedAttempt is the Settlement state at the receive momentum's parent for
// one caller's attempt, as raw tree entries.
type storedAttempt struct {
	values map[string][]byte
	absent [][]byte
}

// storedFor stores a record and one chunk entry per hash for the attempt of caller.
func storedFor(t *testing.T, caller types.Address, startHeight uint64, hashes ...types.Hash) storedAttempt {
	t.Helper()
	mem := db.NewMemDB()
	rk := definition.ChunkedInputRecordKey{DomainId: 1, Caller: caller, PayloadHash: payloadP}
	rec := definition.ChunkedInputRecord{ChunkedInputRecordKey: rk, TargetContract: targetT, PlasmaLimit: plasmaL, TotalSize: sizeS, ChunkCount: uint32(len(hashes)), StartHeight: startHeight, ReceivedCount: uint32(len(hashes))}
	keys := [][]byte{rec.Key()}
	if err := rec.Save(mem); err != nil {
		t.Fatalf("Save record: %v", err)
	}
	for i, h := range hashes {
		c := definition.ChunkedInputChunk{ChunkedInputChunkKey: definition.ChunkedInputChunkKey{ChunkedInputRecordKey: rk, StartHeight: startHeight, ChunkIndex: uint32(i)}, ChunkHash: h}
		if err := c.Save(mem); err != nil {
			t.Fatalf("Save chunk: %v", err)
		}
		keys = append(keys, c.Key())
	}
	a := storedAttempt{values: map[string][]byte{}}
	for _, k := range keys {
		v, err := mem.Get(k)
		if err != nil || len(v) == 0 {
			t.Fatalf("memdb value for %x: %x, %v", k, v, err)
		}
		a.values[string(settlementRaw(k))] = v
	}
	return a
}

// absentRecord proves caller has no record at the receive momentum's parent.
func absentRecord(caller types.Address) storedAttempt {
	k := (&definition.ChunkedInputRecordKey{DomainId: 1, Caller: caller, PayloadHash: payloadP}).Key()
	return storedAttempt{absent: [][]byte{settlementRaw(k)}}
}

// senderOf builds a sender whose chain is blocks plus a finalize, with the
// sends Settlement received in C.
func senderOf(addr types.Address, blocks ...*nom.AccountBlock) e2eSender {
	chain := linkChain(addr, append(blocks, mkFinalize(1, payloadP))...)
	return e2eSender{chain: chain, inC: chain[:len(chain)-1]}
}

func TestFinalizeArgsThroughANode(t *testing.T) {
	h0, h1 := hashN(73), hashN(74)
	both := append(append([]byte(nil), h0[:]...), h1[:]...)
	wantArgs := codec.ChunkedInputFinalizeArgs{TargetContract: targetT, PlasmaLimit: plasmaL, PayloadHash: payloadP, TotalSize: sizeS, ChunksHash: types.NewHash(both)}
	finalizeOf := func(n chunkedNode, a e2eSender) (codec.ChunkedInputFinalizeArgs, bool, error) {
		return n.r.FinalizeArgs(context.Background(), n.fx.DomainID, a.finalize(), n.rm.Momentum.Height)
	}
	noPages := func(t *testing.T, n chunkedNode) {
		t.Helper()
		if got := n.counts.snapshot()[pagesMethod]; got != 0 {
			t.Fatalf("%d account chain page requests, want none", got)
		}
	}

	t.Run("attempt received with the finalize", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		n := newChunkedNode(t, []e2eSender{a}, 0)
		args, admitted, err := finalizeOf(n, a)
		if err != nil || !admitted || args != wantArgs {
			t.Fatalf("args %+v, admitted %v, err %v; want %+v, true, nil", args, admitted, err, wantArgs)
		}
		if got := n.counts.snapshot()[proofMethod]; got != 0 {
			t.Fatalf("%d proof requests, want none", got)
		}
		noPages(t, n)
	})
	t.Run("attempt from the record proven at the parent", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		a.inC = nil
		n := newChunkedNode(t, []e2eSender{a}, 0, storedFor(t, addrA, 40, h0, h1))
		args, admitted, err := finalizeOf(n, a)
		if err != nil || !admitted || args != wantArgs {
			t.Fatalf("args %+v, admitted %v, err %v; want %+v, true, nil", args, admitted, err, wantArgs)
		}
		if got := n.counts.snapshot()[proofMethod]; got != 3 {
			t.Fatalf("%d proof requests, want 3", got)
		}
		noPages(t, n)
	})
	t.Run("a momentum that changes during the reads", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		a.inC = nil
		n := newChunkedNode(t, []e2eSender{a}, 0, storedFor(t, addrA, 40, h0, h1))
		mm := *n.rm.Momentum
		mm.TimestampUnix++
		mm.Hash = mm.ComputeHash()
		n.srv.TamperProof(func(*znndtest.Proof) {
			n.srv.SetMomentum(&nom.DetailedMomentum{Momentum: &mm, AccountBlocks: n.rm.AccountBlocks})
		})
		_, _, err := finalizeOf(n, a)
		mustPlain(t, "changed momentum", err)
		if !strings.Contains(err.Error(), "changed during the read") {
			t.Fatalf("err = %v, want the changed during the read error", err)
		}
		noPages(t, n)
	})
}

func refsOf(entry ledger.AssignmentEntry) []types.Hash {
	var out []types.Hash
	for _, r := range entry.Chunked {
		out = append(out, r.Hash)
	}
	return out
}

func TestAssignmentChunkedFinalize(t *testing.T) {
	h0, h1 := hashN(70), hashN(71)
	fx := znndtest.Load(t)
	sh := fx.Assignment.SendHeight

	t.Run("a finalize entry names its Start and chunk sends, another entry names none", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		got, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0)
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		if len(got) != 2 {
			t.Fatalf("%d entries, want 2", len(got))
		}
		want := []ledger.SendRef{{Hash: a.chain[0].Hash, Height: sh}, {Hash: a.chain[1].Hash, Height: sh}, {Hash: a.chain[2].Hash, Height: sh}}
		if !reflect.DeepEqual(got[0].Chunked, want) {
			t.Fatalf("entry 0 Chunked = %+v, want %+v", got[0].Chunked, want)
		}
		if got[0].SourceAccountBlockHash != a.finalize().Hash {
			t.Fatalf("entry 0 send %s, want the finalize %s", got[0].SourceAccountBlockHash, a.finalize().Hash)
		}
		if got[1].Chunked != nil {
			t.Fatalf("entry 1 Chunked = %+v, want none", got[1].Chunked)
		}
	})

	t.Run("two finalizes in one momentum", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		b := senderOf(addrB, mkOther(), stdStart(1), stdChunk(0, hashN(72)))
		got, err, _ := runChunkedAssignment(t, []e2eSender{a, b}, 0)
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		if !reflect.DeepEqual(refsOf(got[0]), []types.Hash{a.chain[0].Hash, a.chain[1].Hash, a.chain[2].Hash}) ||
			!reflect.DeepEqual(refsOf(got[1]), []types.Hash{b.chain[1].Hash, b.chain[2].Hash}) {
			t.Fatalf("Chunked = %+v and %+v", got[0].Chunked, got[1].Chunked)
		}
	})

	t.Run("a chunk send whose receive failed does not select the bytes", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		// A further chunk for index 0 with another hash, received in C and failed, sits
		// between the chunks and the finalize.
		forged := stdChunk(0, hashN(79))
		chain := linkChain(addrA, a.chain[0], a.chain[1], a.chain[2], forged, mkFinalize(1, payloadP))
		s := e2eSender{chain: chain, inC: chain[:3], failedInC: []*nom.AccountBlock{forged}}
		got, err, _ := runChunkedAssignment(t, []e2eSender{s}, 0)
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		if want := []types.Hash{chain[0].Hash, chain[1].Hash, chain[2].Hash}; !reflect.DeepEqual(refsOf(got[0]), want) {
			t.Fatalf("refs %v, want %v", refsOf(got[0]), want)
		}
	})

	t.Run("a chunk send that was never received does not end up in the run", func(t *testing.T) {
		// c0 of the attempt was never received by Settlement, so Settlement holds no hash for
		// index 0 and the finalize cannot have been accepted: no record, no chunk in C.
		a := senderOf(addrA, stdStart(2), stdChunk(1, h1))
		a.inC = a.chain[1:2]
		_, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0, absentRecord(addrA))
		mustHalt(t, "no record and no Start in C", err)
	})

	t.Run("a record and chunk hashes proven at the parent select the sends", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), mkOther(), stdChunk(1, h1))
		a.inC = nil
		got, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0, storedFor(t, addrA, 40, h0, h1))
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		if want := []types.Hash{a.chain[0].Hash, a.chain[1].Hash, a.chain[3].Hash}; !reflect.DeepEqual(refsOf(got[0]), want) {
			t.Fatalf("refs %v, want %v", refsOf(got[0]), want)
		}
	})

	t.Run("a stored chunk hash that no send carries halts", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		a.inC = nil
		_, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0, storedFor(t, addrA, 40, h0, hashN(78)))
		mustHalt(t, "unmatched stored hash", err)
	})

	t.Run("a Start received in C supersedes the stored attempt", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, hashN(77)), stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		a.inC = a.chain[2:4]
		a.inC = append(a.inC, a.chain[4])
		got, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0, storedFor(t, addrA, 40, hashN(77), hashN(76)))
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		if want := []types.Hash{a.chain[2].Hash, a.chain[3].Hash, a.chain[4].Hash}; !reflect.DeepEqual(refsOf(got[0]), want) {
			t.Fatalf("refs %v, want %v", refsOf(got[0]), want)
		}
	})

	t.Run("a finalize with an unreceived chunk and no record halts", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		a.inC = a.chain[:2] // chunk 1 is on the chain but C did not receive it
		_, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0, absentRecord(addrA))
		mustHalt(t, "unreceived chunk", err)
	})

	t.Run("a ref confirmed at a momentum that does not list it is a plain error", func(t *testing.T) {
		a := senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1))
		a.confirmAt = map[types.Hash]uint64{a.chain[1].Hash: sh - 1}
		_, err, _ := runChunkedAssignment(t, []e2eSender{a}, 0)
		mustPlain(t, "unlisted ref", err)
		if !strings.Contains(err.Error(), "does not list chunk send") {
			t.Fatalf("error %q lacks %q", err, "does not list chunk send")
		}
	})

	t.Run("node requests grow with the finalizes, not with the receives", func(t *testing.T) {
		build := func(k int) []e2eSender {
			all := []e2eSender{
				senderOf(addrA, stdStart(2), stdChunk(0, h0), stdChunk(1, h1)),
				senderOf(addrB, stdStart(1), stdChunk(0, hashN(72))),
			}
			return all[:k]
		}
		run := func(k, noise int) map[string]int {
			_, err, counts := runChunkedAssignment(t, build(k), noise)
			if err != nil {
				t.Fatalf("Assignment k=%d noise=%d: %v", k, noise, err)
			}
			return counts
		}
		base, one, oneNoisy, two := run(0, 0), run(1, 0), run(1, 50), run(2, 50)
		if !reflect.DeepEqual(one, oneNoisy) {
			t.Fatalf("requests with 50 more receives %v differ from %v", oneNoisy, one)
		}
		delta := func(more, less map[string]int) map[string]int {
			d := map[string]int{}
			for k, v := range more {
				if v != less[k] {
					d[k] = v - less[k]
				}
			}
			return d
		}
		want := map[string]int{pagesMethod: 1}
		if d := delta(one, base); !reflect.DeepEqual(d, want) {
			t.Fatalf("the first finalize adds requests %v, want %v", d, want)
		}
		if d := delta(two, oneNoisy); !reflect.DeepEqual(d, want) {
			t.Fatalf("the second finalize adds requests %v, want %v", d, want)
		}
	})
}
