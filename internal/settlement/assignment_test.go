package settlement

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

func newAssignmentReader(t *testing.T, fx *znndtest.Fixture) (*znndtest.Server, *Reader) {
	t.Helper()
	srv := znndtest.NewServer(t, fx, fx.Assignment.ReceiveHeight+10)
	return srv, NewReader(znnd.NewClient(srv.URL))
}

func hashOf(t *testing.T, fx *znndtest.Fixture, height uint64) types.Hash {
	t.Helper()
	return fx.DetailedMomentum(t, height).Momentum.Hash
}

func wantEntries(t *testing.T, fx *znndtest.Fixture) []ledger.AssignmentEntry {
	t.Helper()
	var out []ledger.AssignmentEntry
	for _, e := range fx.Assignment.Entries {
		e.InputChainValueAfter = fx.OrdinalRecord(t, fx.Assignment.ReceiveHeight, fx.DomainID, e.Ordinal).InputChainValueAfter
		out = append(out, ledger.AssignmentEntry{
			Ordinal:                e.Ordinal,
			GlobalInputIndex:       e.GlobalInputIndex,
			SourceAccountBlockHash: e.SourceAccountBlockHash,
			SendMomentumHeight:     e.SendMomentumHeight,
			InputChainValueAfter:   e.InputChainValueAfter,
		})
	}
	return out
}

func mustHaltWith(t *testing.T, name string, err error, text string) {
	t.Helper()
	mustHalt(t, name, err)
	if !strings.Contains(err.Error(), text) {
		t.Fatalf("%s: error %q lacks %q", name, err, text)
	}
}

func TestAssignmentAcceptance(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	a := fx.Assignment
	c0 := fx.Expected.DomainInputCounter

	got, err := r.Assignment(fx.DomainID, a.ReceiveHeight, hashOf(t, fx, a.ReceiveHeight), c0)
	if err != nil {
		t.Fatalf("Assignment: %v", err)
	}
	if want := wantEntries(t, fx); !reflect.DeepEqual(got, want) {
		t.Fatalf("Assignment = %+v, want %+v", got, want)
	}
	if len(got) != 2 {
		t.Fatalf("got %d entries, want 2", len(got))
	}
	if got[1].GlobalInputIndex <= got[0].GlobalInputIndex {
		t.Fatalf("global input indexes %d, %d do not strictly increase", got[0].GlobalInputIndex, got[1].GlobalInputIndex)
	}
	for _, e := range got {
		if e.SourceAccountBlockHash == a.RejectedSendHash {
			t.Fatalf("entry %+v carries the rejected send", e)
		}
		if e.SendMomentumHeight != a.SendHeight {
			t.Fatalf("entry %+v has send height %d, want %d", e, e.SendMomentumHeight, a.SendHeight)
		}
	}
}

func TestAssignmentNoSettlementBlock(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	for _, h := range []uint64{fx.Assignment.EmptyHeight, fx.Assignment.PreStateRootEmptyHeight} {
		got, err := r.Assignment(fx.DomainID, h, hashOf(t, fx, h), 0)
		if err != nil || got != nil {
			t.Fatalf("Assignment at %d = %v, %v; want nil, nil", h, got, err)
		}
	}
}

func TestAssignmentPreStateRootSettlement(t *testing.T) {
	fx := znndtest.Load(t)
	srv, r := newAssignmentReader(t, fx)
	dm := fx.DetailedMomentum(t, fx.Assignment.PreStateRootEmptyHeight)
	dm.Momentum.Content = append(dm.Momentum.Content, &types.AccountHeader{Address: types.SettlementContract, HashHeight: types.HashHeight{Hash: types.Hash{0x5e}, Height: 1}})
	dm.Momentum.Hash = dm.Momentum.ComputeHash()
	srv.SetMomentum(dm)
	_, err := r.Assignment(fx.DomainID, dm.Momentum.Height, dm.Momentum.Hash, 0)
	mustHaltWith(t, "pre-state-root Settlement momentum", err, "StateRootSpork must be active before OffchainExecutionSpork")
}

func TestAssignmentOtherHash(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	other := types.Hash{0x01}
	_, err := r.Assignment(fx.DomainID, fx.Assignment.ReceiveHeight, other, fx.Expected.DomainInputCounter-1)
	mustPlain(t, "another hash", err)
	if want := fmt.Sprintf("not %s", other); !strings.Contains(err.Error(), want) {
		t.Fatalf("error %q lacks %q", err, want)
	}
}

func TestAssignmentCursor(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	rh := fx.Assignment.ReceiveHeight
	hash := hashOf(t, fx, rh)
	c0 := fx.Expected.DomainInputCounter
	count := c0 + uint64(len(fx.Assignment.Entries))

	_, err := r.Assignment(fx.DomainID, rh, hash, c0-1)
	mustHaltWith(t, "behind", err, "is behind Settlement")
	for _, next := range []uint64{c0 + 1, count} {
		_, err = r.Assignment(fx.DomainID, rh, hash, next)
		mustHaltWith(t, "ahead", err, "is ahead of Settlement")
	}
	_, err = r.Assignment(fx.DomainID, rh, hash, count+1)
	mustHaltWith(t, "below", err, "is below the worker's next ordinal")

	got, err := r.Assignment(fx.EmptyDomainID, rh, hash, 0)
	if err != nil || got != nil {
		t.Fatalf("Assignment(empty domain) = %v, %v; want nil, nil", got, err)
	}
}

// A worker whose next ordinal is far behind Settlement halts before
// any ordinal is read: one request costs one proof read, the
// received-input counter.
func TestAssignmentBoundsTheReadsOfABehindWorker(t *testing.T) {
	fx := znndtest.Load(t)
	srv, r := newAssignmentReader(t, fx)
	rh := fx.Assignment.ReceiveHeight
	count := fx.Expected.DomainInputCounter + uint64(len(fx.Assignment.Entries))

	succ := uint64(0)
	for _, b := range fx.DetailedMomentum(t, rh).AccountBlocks {
		if b.Address == types.SettlementContract && b.BlockType == nom.BlockTypeContractReceive && bytes.Equal(b.Data, receiveSuccess) {
			succ++
		}
	}
	if count <= succ {
		t.Fatalf("fixture: count %d does not exceed the %d successful receives", count, succ)
	}

	var proofs atomic.Int32
	srv.TamperProof(func(*znndtest.Proof) { proofs.Add(1) })
	_, err := r.Assignment(fx.DomainID, rh, hashOf(t, fx, rh), 0)
	mustHaltWith(t, "behind", err, "is behind Settlement")
	if n := proofs.Load(); n != 1 {
		t.Fatalf("proof reads = %d, want 1", n)
	}
}

func TestAssignmentBoundIsExactAtTheLimit(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	count := fx.Expected.DomainInputCounter + uint64(len(fx.Assignment.Entries))
	succ := uint64(0)
	for _, b := range fx.DetailedMomentum(t, rh).AccountBlocks {
		if b.Address == types.SettlementContract && b.BlockType == nom.BlockTypeContractReceive && bytes.Equal(b.Data, receiveSuccess) {
			succ++
		}
	}
	if count <= succ {
		t.Fatalf("fixture: count %d does not exceed the %d successful receives", count, succ)
	}

	run := func(next uint64) (int32, error) {
		srv, r := newAssignmentReader(t, fx)
		var proofs atomic.Int32
		srv.TamperProof(func(*znndtest.Proof) { proofs.Add(1) })
		_, err := r.Assignment(fx.DomainID, rh, hashOf(t, fx, rh), next)
		return proofs.Load(), err
	}

	if n, err := run(count - succ - 1); n != 1 || err == nil || !strings.Contains(err.Error(), "is behind Settlement") {
		t.Fatalf("one over the limit: proof reads = %d, err = %v; want 1 read and the behind halt", n, err)
	}
	if n, _ := run(count - succ); n < 2 {
		t.Fatalf("at the limit: proof reads = %d, want the ordinal loop to run (at least 2)", n)
	}
}

func TestAssignmentNodeFaults(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	hash := hashOf(t, fx, rh)
	c0 := fx.Expected.DomainInputCounter

	t.Run("down", func(t *testing.T) {
		srv, r := newAssignmentReader(t, fx)
		srv.SetDown(true)
		_, err := r.Assignment(fx.DomainID, rh, hash, c0)
		mustPlain(t, "down", err)
	})

	t.Run("tampered proof", func(t *testing.T) {
		srv, r := newAssignmentReader(t, fx)
		srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0xff })
		_, err := r.Assignment(fx.DomainID, rh, hash, c0)
		mustHalt(t, "tampered proof", err)
	})

	t.Run("no account blocks", func(t *testing.T) {
		cp := *fx
		cp.AccountBlocks = nil
		_, r := newAssignmentReader(t, &cp)
		_, err := r.Assignment(fx.DomainID, rh, hash, c0)
		mustPlain(t, "no account blocks", err)
	})

	t.Run("send confirmed in a momentum that does not list it", func(t *testing.T) {
		cp := *fx
		cp.AccountBlocks = nil
		for _, raw := range fx.AccountBlocks {
			var b map[string]any
			if err := json.Unmarshal(raw, &b); err != nil {
				t.Fatal(err)
			}
			if b["hash"] == fx.Assignment.Entries[0].SourceAccountBlockHash.String() {
				b["confirmationDetail"].(map[string]any)["momentumHeight"] = fx.Assignment.SendHeight - 1
			}
			out, err := json.Marshal(b)
			if err != nil {
				t.Fatal(err)
			}
			cp.AccountBlocks = append(cp.AccountBlocks, out)
		}
		_, r := newAssignmentReader(t, &cp)
		_, err := r.Assignment(fx.DomainID, rh, hash, c0)
		mustPlain(t, "wrong send height", err)
		if !strings.Contains(err.Error(), "does not list send") {
			t.Fatalf("error %q lacks %q", err, "does not list send")
		}
	})
}

func TestAssignmentSendHeightAboveRead(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	hash := hashOf(t, fx, rh)
	cp := *fx
	cp.AccountBlocks = nil
	for _, raw := range fx.AccountBlocks {
		var b map[string]any
		if err := json.Unmarshal(raw, &b); err != nil {
			t.Fatal(err)
		}
		if b["hash"] == fx.Assignment.Entries[0].SourceAccountBlockHash.String() {
			b["confirmationDetail"].(map[string]any)["momentumHeight"] = rh + 1
		}
		out, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		cp.AccountBlocks = append(cp.AccountBlocks, out)
	}
	_, r := newAssignmentReader(t, &cp)
	_, err := r.Assignment(fx.DomainID, rh, hash, fx.Expected.DomainInputCounter)
	mustPlain(t, "send height above the read height", err)
	if !strings.Contains(err.Error(), "outside [1,") {
		t.Fatalf("error %q lacks %q", err, "outside [1,")
	}
}

func TestCheckedMomentumAndSettlementReceives(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	hash := hashOf(t, fx, rh)

	dm := fx.DetailedMomentum(t, rh)
	m, ran, received, receives, err := settlementReceives([]*nom.DetailedMomentum{dm}, rh, hash)
	if err != nil || !ran || m.Hash != hash {
		t.Fatalf("settlementReceives = %v, %v, %v; want the momentum and ran", m, ran, err)
	}
	sends := []types.Hash{fx.Assignment.RejectedSendHash}
	for _, e := range fx.Assignment.Entries {
		sends = append(sends, e.SourceAccountBlockHash)
	}
	for _, s := range sends {
		if !received[s] {
			t.Fatalf("received set lacks send %s", s)
		}
	}
	inReceives := map[types.Hash]bool{}
	for i, b := range receives {
		if i > 0 && receives[i-1].Height >= b.Height {
			t.Fatalf("receives not ascending by Height at index %d", i)
		}
		inReceives[b.FromBlockHash] = true
	}
	for _, s := range sends {
		if !inReceives[s] {
			t.Fatalf("receives lacks a block for send %s", s)
		}
	}

	settlementIdx := func(dm *nom.DetailedMomentum) []int {
		var idx []int
		for i, b := range dm.AccountBlocks {
			if b.Address == types.SettlementContract {
				idx = append(idx, i)
			}
		}
		return idx
	}
	cases := []struct {
		name   string
		mutate func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash)
	}{
		{"empty list", func(*nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) { return nil, rh, hash }},
		{"height mismatch", func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) {
			return []*nom.DetailedMomentum{dm}, rh + 1, hash
		}},
		{"nil content entry", func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) {
			dm.Momentum.Content = append([]*types.AccountHeader{nil}, dm.Momentum.Content...)
			return []*nom.DetailedMomentum{dm}, rh, hash
		}},
		{"hash does not recompute", func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) {
			dm.Momentum.Hash = types.Hash{0x02}
			return []*nom.DetailedMomentum{dm}, rh, types.Hash{0x02}
		}},
		{"Settlement block removed", func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) {
			i := settlementIdx(dm)[0]
			dm.AccountBlocks = append(dm.AccountBlocks[:i:i], dm.AccountBlocks[i+1:]...)
			return []*nom.DetailedMomentum{dm}, rh, hash
		}},
		{"receive FromBlockHash changed", func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) {
			for _, i := range settlementIdx(dm) {
				if b := dm.AccountBlocks[i]; b.BlockType == nom.BlockTypeContractReceive {
					b.FromBlockHash = types.Hash{0x04}
					break
				}
			}
			return []*nom.DetailedMomentum{dm}, rh, hash
		}},
		{"nil descendant", func(dm *nom.DetailedMomentum) ([]*nom.DetailedMomentum, uint64, types.Hash) {
			b := dm.AccountBlocks[settlementIdx(dm)[0]]
			b.DescendantBlocks = append(b.DescendantBlocks, nil)
			return []*nom.DetailedMomentum{dm}, rh, hash
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ms, h, hh := tc.mutate(fx.DetailedMomentum(t, rh))
			_, _, _, _, err := settlementReceives(ms, h, hh)
			mustPlain(t, tc.name, err)
		})
	}
}

func TestAssignmentReorgMidRead(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	hash := hashOf(t, fx, rh)
	c0 := fx.Expected.DomainInputCounter

	alt := fx.DetailedMomentum(t, rh)
	alt.Momentum.StateRoot = types.Hash{0x03}
	alt.Momentum.Hash = alt.Momentum.ComputeHash()

	// Proof reads: 1 is the counter, 2 and 3 the served ordinals, 4 ordinal c0-1. The last run
	// swaps the momentum on read 4 and leaves the roots alone, so only the final re-check sees it.
	for _, tc := range []struct {
		name     string
		n        int32
		rewrite  bool
		wantText string
	}{
		{"counter read", 1, true, "changed during the read"},
		{"ordinal read", 2, true, "changed during the read"},
		{"previous ordinal read", 4, true, "changed during the read"},
		{"final re-check", 4, false, "changed during the read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, r := newAssignmentReader(t, fx)
			var calls atomic.Int32
			srv.TamperProof(func(p *znndtest.Proof) {
				k := calls.Add(1)
				if k == tc.n {
					srv.SetMomentum(alt)
				}
				if tc.rewrite && k >= tc.n {
					p.Root = alt.Momentum.StateRoot
				}
			})
			_, err := r.Assignment(fx.DomainID, rh, hash, c0)
			mustPlain(t, tc.name, err)
			if !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("error %q lacks %q", err, tc.wantText)
			}
		})
	}
}

// A cursor whose previous ordinal is absent from the proven state, as when a batch swept it
// before the receive momentum, is not ahead of Settlement. The fixture has no such ordinal, so
// the test serves proofs from its own tree under a momentum with the matching state root.
func TestAssignmentSweptPreviousOrdinal(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	c0 := fx.Expected.DomainInputCounter

	var atR []znndtest.FixtureProof
	for _, p := range fx.Proofs {
		if p.Height == rh {
			atR = append(atR, p)
		}
	}
	// Proofs at R: counter 1, counter 2, then ordinals c0-1 .. count-1.
	if uint64(len(atR)) != 2+1+uint64(len(fx.Assignment.Entries)) {
		t.Fatalf("fixture holds %d proofs at height %d, want %d", len(atR), rh, 3+len(fx.Assignment.Entries))
	}
	swept := atR[2].Key
	tree := trie.NewCompactTree()
	pathOf := func(key []byte) trie.Path { return trie.Path(types.NewHash(key)) }
	for i, p := range atR {
		if i != 2 && len(p.Result.Value) > 0 {
			tree.Insert(pathOf(p.Key), p.Result.Value)
		}
	}
	root := tree.Root()

	alt := fx.DetailedMomentum(t, rh)
	alt.Momentum.StateRoot = root
	alt.Momentum.Hash = alt.Momentum.ComputeHash()

	synth := *fx
	synth.Proofs = nil
	for _, p := range atR {
		_, value, proof := tree.ProveByPath(pathOf(p.Key))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
			Height: rh,
			Key:    p.Key,
			Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
		})
	}
	if present, _, _ := tree.ProveByPath(pathOf(swept)); present {
		t.Fatal("swept ordinal is present in the synthetic tree")
	}

	srv := znndtest.NewServer(t, &synth, rh+10)
	srv.SetMomentum(alt)
	r := NewReader(znnd.NewClient(srv.URL))

	got, err := r.Assignment(fx.DomainID, rh, alt.Momentum.Hash, c0)
	if err != nil {
		t.Fatalf("Assignment with a swept previous ordinal: %v", err)
	}
	if want := wantEntries(t, fx); !reflect.DeepEqual(got, want) {
		t.Fatalf("Assignment = %+v, want %+v", got, want)
	}
}

func TestAssignmentSharedSend(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	c0 := fx.Expected.DomainInputCounter

	var atR []znndtest.FixtureProof
	for _, p := range fx.Proofs {
		if p.Height == rh {
			atR = append(atR, p)
		}
	}
	if uint64(len(atR)) != 2+1+uint64(len(fx.Assignment.Entries)) {
		t.Fatalf("fixture holds %d proofs at height %d, want %d", len(atR), rh, 3+len(fx.Assignment.Entries))
	}
	if len(atR[3].Result.Value) == 0 || len(atR[4].Result.Value) == 0 || bytes.Equal(atR[3].Result.Value, atR[4].Result.Value) {
		t.Fatal("fixture proofs 3 and 4 at the receive height need non-empty, differing values")
	}
	tree := trie.NewCompactTree()
	pathOf := func(key []byte) trie.Path { return trie.Path(types.NewHash(key)) }
	for i, p := range atR {
		if len(p.Result.Value) == 0 {
			continue
		}
		v := p.Result.Value
		if i == 4 {
			v = atR[3].Result.Value
		}
		tree.Insert(pathOf(p.Key), v)
	}
	root := tree.Root()

	alt := fx.DetailedMomentum(t, rh)
	alt.Momentum.StateRoot = root
	alt.Momentum.Hash = alt.Momentum.ComputeHash()

	synth := *fx
	synth.Proofs = nil
	for _, p := range atR {
		_, value, proof := tree.ProveByPath(pathOf(p.Key))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
			Height: rh,
			Key:    p.Key,
			Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
		})
	}

	srv := znndtest.NewServer(t, &synth, rh+10)
	srv.SetMomentum(alt)
	r := NewReader(znnd.NewClient(srv.URL))

	_, err := r.Assignment(fx.DomainID, rh, alt.Momentum.Hash, c0)
	mustHaltWith(t, "shared send", err, "share send")
}

func TestOneInputPerSend(t *testing.T) {
	e := func(ord uint64, h byte) ledger.AssignmentEntry {
		return ledger.AssignmentEntry{Ordinal: ord, SourceAccountBlockHash: types.Hash{h}}
	}
	if err := oneInputPerSend(10, 1, []ledger.AssignmentEntry{e(0, 1), e(1, 2), e(2, 3)}); err != nil {
		t.Fatalf("distinct sends: %v", err)
	}
	if err := oneInputPerSend(10, 1, nil); err != nil {
		t.Fatalf("no entries: %v", err)
	}
	err := oneInputPerSend(10, 1, []ledger.AssignmentEntry{e(4, 1), e(5, 2), e(6, 1)})
	mustHalt(t, "shared send", err)
	if !strings.Contains(err.Error(), "4") || !strings.Contains(err.Error(), "6") {
		t.Fatalf("err = %v, want it to name ordinals 4 and 6", err)
	}
}

func TestAdmittedPositions(t *testing.T) {
	pack := func(name string, args ...any) []byte {
		return definition.ABISettlement.PackMethodPanic(name, args...)
	}
	h := func(b byte) types.Hash { return types.Hash{b} }
	ok := []byte{0, 0, 0, 0, 0, 0, 0, 1}
	fail := []byte{0, 0, 0, 0, 0, 0, 0, 2}
	deposit := func(d uint32) []byte {
		return pack(definition.SettlementDepositMethodName, d, h(0xaa), uint64(1))
	}
	callL2 := func(d uint32) []byte {
		return pack(definition.SettlementCallL2MethodName, d, h(0xaa), uint64(1), []byte{1})
	}
	receipts := []settlementReceipt{
		{status: ok, send: h(1), sendData: deposit(2)},
		{status: fail, send: h(2)},
		{status: ok, send: h(3), sendData: pack(definition.SettlementSubmitBatchMethodName, []byte{1})},
		{status: ok, send: h(4), sendData: nil},
		{status: ok, send: h(5), sendData: pack(definition.SettlementChunkedInputStartMethodName, uint32(1), h(0xaa), uint64(1), h(0xbb), uint64(1), uint32(1))},
		{status: ok, send: h(6), sendData: callL2(1)},
		{status: ok, send: h(7), sendData: pack(definition.SettlementSubmitBatchMethodName, []byte{2})},
		{status: fail, send: h(8)},
		{status: ok, send: h(9), sendData: deposit(2)},
		{status: ok, send: h(10), sendData: pack(definition.SettlementBuyStorageMethodName, uint32(1), h(0xaa), uint64(1))},
	}
	got, err := admittedPositions(50, 1, receipts, 10, 6)
	if err != nil {
		t.Fatalf("admittedPositions: %v", err)
	}
	want := []admitted{{send: h(6), global: 7, at: 5}, {send: h(10), global: 9, at: 9}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("admittedPositions = %+v, want %+v", got, want)
	}

	_, err = admittedPositions(50, 1, receipts, 3, 0)
	mustHaltWith(t, "counter below total", err, "is below the 4 inputs")

	_, err = admittedPositions(50, 1, receipts, 10, 5)
	mustHaltWith(t, "counter change disagrees", err, "moved from 5 to 10 across this momentum, but Settlement admitted 4")

	none := []settlementReceipt{receipts[1], receipts[2], receipts[3], receipts[4], receipts[6], receipts[7]}
	got, err = admittedPositions(50, 1, none, 0, 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("no admitting receipts: %+v, %v; want an empty list", got, err)
	}
}

func TestAdmittedBefore(t *testing.T) {
	pack := func(name string, args ...any) []byte {
		return definition.ABISettlement.PackMethodPanic(name, args...)
	}
	h := func(b byte) types.Hash { return types.Hash{b} }
	ok := []byte{0, 0, 0, 0, 0, 0, 0, 1}
	fail := []byte{0, 0, 0, 0, 0, 0, 0, 2}
	deposit := func(d uint32) []byte {
		return pack(definition.SettlementDepositMethodName, d, h(0xaa), uint64(1))
	}
	callL2 := func(d uint32) []byte {
		return pack(definition.SettlementCallL2MethodName, d, h(0xaa), uint64(1), []byte{1})
	}
	submit := func(d uint32, b uint64) []byte {
		c := make([]byte, 18)
		binary.BigEndian.PutUint32(c[6:10], d)
		binary.BigEndian.PutUint64(c[10:18], b)
		return pack(definition.SettlementSubmitBatchMethodName, c)
	}
	base := func() []settlementReceipt {
		return []settlementReceipt{
			{status: ok, send: h(1), sendData: deposit(1)},
			{status: ok, send: h(2), sendData: callL2(2)},
			{status: fail, send: h(3)},
			{status: ok, send: h(4), sendData: submit(1, 4)},
			{status: ok, send: h(5), sendData: submit(1, 5)},
			{status: ok, send: h(6), sendData: callL2(1)},
		}
	}
	const noAccept = "holds no successful Settlement receive accepting domain 1 batch 5"

	t.Run("inputs before the accepting receive", func(t *testing.T) {
		got, err := admittedBefore(50, 1, 5, base(), 13, 10)
		want := []AdmittedInput{{h(1), 10}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("admittedBefore = %+v, %v; want %+v", got, err, want)
		}
	})

	t.Run("an input between two acceptances", func(t *testing.T) {
		receipts := []settlementReceipt{
			{status: ok, send: h(1), sendData: deposit(1)},
			{status: ok, send: h(4), sendData: submit(1, 4)},
			{status: ok, send: h(7), sendData: callL2(1)},
			{status: ok, send: h(5), sendData: submit(1, 5)},
		}
		got, err := admittedBefore(50, 1, 4, receipts, 12, 10)
		want := []AdmittedInput{{h(1), 10}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("batch 4 = %+v, %v; want %+v", got, err, want)
		}
		got, err = admittedBefore(50, 1, 5, receipts, 12, 10)
		want = []AdmittedInput{{h(1), 10}, {h(7), 11}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("batch 5 = %+v, %v; want %+v", got, err, want)
		}
	})

	t.Run("several acceptances with other domains' inputs and a failed receive between", func(t *testing.T) {
		receipts := []settlementReceipt{
			{status: ok, send: h(1), sendData: deposit(1)},
			{status: ok, send: h(2), sendData: callL2(2)},
			{status: ok, send: h(4), sendData: submit(1, 4)},
			{status: fail, send: h(3), sendData: deposit(1)},
			{status: ok, send: h(7), sendData: callL2(1)},
			{status: ok, send: h(8), sendData: deposit(2)},
			{status: ok, send: h(5), sendData: submit(1, 5)},
			{status: ok, send: h(9), sendData: callL2(1)},
			{status: ok, send: h(6), sendData: submit(1, 6)},
		}
		for _, tc := range []struct {
			batch uint64
			want  []AdmittedInput
		}{
			{4, []AdmittedInput{{h(1), 10}}},
			{5, []AdmittedInput{{h(1), 10}, {h(7), 12}}},
			{6, []AdmittedInput{{h(1), 10}, {h(7), 12}, {h(9), 14}}},
		} {
			got, err := admittedBefore(50, 1, tc.batch, receipts, 15, 10)
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("batch %d = %+v, %v; want %+v", tc.batch, got, err, tc.want)
			}
		}
	})

	t.Run("nothing before the acceptance", func(t *testing.T) {
		got, err := admittedBefore(50, 1, 5, base()[4:], 11, 10)
		if err != nil || len(got) != 0 {
			t.Fatalf("admittedBefore = %+v, %v; want an empty list", got, err)
		}
	})

	t.Run("a failed accepting receive is not the acceptance", func(t *testing.T) {
		receipts := base()
		receipts[4].status = fail
		_, err := admittedBefore(50, 1, 5, receipts, 13, 10)
		mustPlain(t, "failed receive", err)
		if !strings.Contains(err.Error(), noAccept) {
			t.Fatalf("error %q lacks %q", err, noAccept)
		}
	})

	t.Run("another domain's batch", func(t *testing.T) {
		receipts := base()
		receipts[4].sendData = submit(2, 5)
		_, err := admittedBefore(50, 1, 5, receipts, 13, 10)
		mustPlain(t, "another domain", err)
		if !strings.Contains(err.Error(), noAccept) {
			t.Fatalf("error %q lacks %q", err, noAccept)
		}
	})

	t.Run("a short commitment", func(t *testing.T) {
		receipts := base()
		receipts[4].sendData = pack(definition.SettlementSubmitBatchMethodName, make([]byte, 17))
		_, err := admittedBefore(50, 1, 5, receipts, 13, 10)
		mustPlain(t, "short commitment", err)
		if !strings.Contains(err.Error(), noAccept) {
			t.Fatalf("error %q lacks %q", err, noAccept)
		}
	})

	t.Run("counters that disagree with the receives", func(t *testing.T) {
		_, err := admittedBefore(50, 1, 5, base(), 12, 10)
		mustHaltWith(t, "counters", err, "moved from 10 to 12 across this momentum")
	})
}

func TestAdmittedBeforeReadsTheMomentum(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	rh := fx.Assignment.ReceiveHeight
	m := fx.DetailedMomentum(t, rh).Momentum

	_, err := r.AdmittedBefore(fx.DomainID, rh, types.Hash{1}, m.PreviousHash, 0)
	mustPlain(t, "wrong momentum hash", err)
	if !strings.Contains(err.Error(), ", not ") {
		t.Fatalf("wrong momentum hash: error %q lacks \", not \"", err)
	}

	_, err = r.AdmittedBefore(fx.DomainID, rh, m.Hash, types.Hash{1}, 0)
	mustPlain(t, "wrong parent hash", err)
	if !strings.Contains(err.Error(), "is not the parent") {
		t.Fatalf("wrong parent hash: error %q lacks \"is not the parent\"", err)
	}

	_, err = r.AdmittedBefore(fx.DomainID, rh, m.Hash, m.PreviousHash, 1<<40)
	mustPlain(t, "no accepting receive", err)
	if !strings.Contains(err.Error(), "holds no successful Settlement receive accepting") {
		t.Fatalf("no accepting receive: error %q lacks the accepting receive text", err)
	}
}

func TestSettlementReceivesSortedWhateverOrderTheNodeReturns(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	dm := fx.DetailedMomentum(t, rh)
	c := dm.Momentum.Content
	for i, j := 0, len(c)-1; i < j; i, j = i+1, j-1 {
		c[i], c[j] = c[j], c[i]
	}
	dm.Momentum.Hash = dm.Momentum.ComputeHash()
	_, _, _, receives, err := settlementReceives([]*nom.DetailedMomentum{dm}, rh, dm.Momentum.Hash)
	if err != nil || len(receives) < 2 {
		t.Fatalf("settlementReceives = %d receives, %v; want at least 2", len(receives), err)
	}
	for i := 1; i < len(receives); i++ {
		if receives[i-1].Height >= receives[i].Height {
			t.Fatalf("receives not ascending by Height at index %d", i)
		}
	}
}

func TestAdmittedPositionsUndecodableArguments(t *testing.T) {
	data := definition.ABISettlement.PackMethodPanic(definition.SettlementDepositMethodName, uint32(1), types.Hash{0xaa}, uint64(1))
	receipts := []settlementReceipt{{status: receiveSuccess, send: types.Hash{1}, sendData: data[:len(data)-8]}}
	_, err := admittedPositions(50, 1, receipts, 1, 0)
	mustHaltWith(t, "truncated arguments", err, "arguments do not decode")
}

func TestAdmittingMethodsMatchSettlement(t *testing.T) {
	nonAdmitting := map[string]bool{
		definition.SettlementUpdateMethodName:             true,
		definition.SettlementReleaseWithdrawalsMethodName: true,
		definition.SettlementCollectRewardMethodName:      true,
		definition.SettlementRegisterExecutorMethodName:   true,
		definition.SettlementSetPeripheryConfigMethodName: true,
		definition.SettlementRegisterDomainMethodName:     true,
		definition.SettlementSetDomainConfigMethodName:    true,
		definition.SettlementSetAssetConfigMethodName:     true,
		definition.SettlementSetApprovedDAModesMethodName: true,
		definition.SettlementSubmitBatchMethodName:        true,
		definition.SettlementRelayMessageMethodName:       true,
		definition.SettlementPauseMethodName:              true,
		definition.SettlementChunkedInputStartMethodName:  true,
		definition.SettlementChunkedInputChunkMethodName:  true,
	}
	for name := range definition.ABISettlement.Methods {
		if !admittingMethods[name] && !nonAdmitting[name] {
			t.Errorf("Settlement method %s is in neither admittingMethods nor nonAdmitting", name)
		}
	}
	for _, set := range []map[string]bool{admittingMethods, nonAdmitting} {
		for name := range set {
			if _, ok := definition.ABISettlement.Methods[name]; !ok {
				t.Errorf("method %s is not in the Settlement ABI", name)
			}
		}
	}
}

func TestReceiveSuccessMatchesFixture(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	dm := fx.DetailedMomentum(t, rh)
	dataOf := func(send types.Hash) []byte {
		for _, b := range dm.AccountBlocks {
			if b.Address == types.SettlementContract && b.BlockType == nom.BlockTypeContractReceive && b.FromBlockHash == send {
				return b.Data
			}
		}
		t.Fatalf("no Settlement receive of send %s at height %d", send, rh)
		return nil
	}
	for _, e := range fx.Assignment.Entries {
		if d := dataOf(e.SourceAccountBlockHash); !bytes.Equal(d, receiveSuccess) {
			t.Fatalf("receive of send %s has Data %x, want %x", e.SourceAccountBlockHash, d, receiveSuccess)
		}
	}
	if d := dataOf(fx.Assignment.RejectedSendHash); bytes.Equal(d, receiveSuccess) {
		t.Fatalf("receive of the rejected send has Data %x, want a failure", d)
	}
}

// An ordinal consumed in the receive momentum is absent from the
// proven state. The test serves proofs from its own tree under a
// momentum with the matching state root.
func TestAssignmentConsumedInMomentum(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	c0 := fx.Expected.DomainInputCounter
	entries := wantEntries(t, fx)

	var atR []znndtest.FixtureProof
	for _, p := range fx.Proofs {
		if p.Height == rh {
			atR = append(atR, p)
		}
	}
	if uint64(len(atR)) != 2+1+uint64(len(entries)) || len(entries) < 2 {
		t.Fatalf("fixture holds %d proofs at height %d for %d entries, want %d", len(atR), rh, len(entries), 3+len(entries))
	}

	// Precondition: the fixture's receives match the layout the rows rely on.
	known := map[types.Hash]bool{}
	for _, raw := range fx.AccountBlocks {
		var head struct {
			Hash types.Hash `json:"hash"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			t.Fatalf("decode fixture account block: %v", err)
		}
		known[head.Hash] = true
	}
	admittedSends := map[types.Hash]bool{}
	for _, b := range fx.DetailedMomentum(t, rh).AccountBlocks {
		if b.Address != types.SettlementContract || b.BlockType != nom.BlockTypeContractReceive {
			continue
		}
		if !known[b.FromBlockHash] {
			t.Fatalf("fixture: Settlement receive at height %d of send %s, which fx.AccountBlocks lacks", rh, b.FromBlockHash)
		}
		if !bytes.Equal(b.Data, receiveSuccess) {
			continue
		}
		var sendData []byte
		for _, raw := range fx.AccountBlocks {
			var blk struct {
				Hash types.Hash `json:"hash"`
				Data []byte     `json:"data"`
			}
			if err := json.Unmarshal(raw, &blk); err != nil {
				t.Fatalf("decode fixture account block: %v", err)
			}
			if blk.Hash == b.FromBlockHash {
				sendData = blk.Data
			}
		}
		if m, err := definition.ABISettlement.MethodById(sendData); err == nil && admittingMethods[m.Name] {
			admittedSends[b.FromBlockHash] = true
		}
	}
	if len(admittedSends) != len(entries) {
		t.Fatalf("fixture: %d successful admitting receives at height %d, want the %d entries' sends", len(admittedSends), rh, len(entries))
	}
	for _, e := range entries {
		if !admittedSends[e.SourceAccountBlockHash] {
			t.Fatalf("fixture: entry send %s is not a successful admitting receive at height %d", e.SourceAccountBlockHash, rh)
		}
	}
	if entries[1].GlobalInputIndex != entries[0].GlobalInputIndex+1 {
		t.Fatalf("fixture: entry global indices %d and %d are not consecutive", entries[0].GlobalInputIndex, entries[1].GlobalInputIndex)
	}

	raw := func(key []byte) []byte {
		return append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), key...)
	}
	pathOf := func(key []byte) trie.Path { return trie.Path(types.NewHash(key)) }

	// tweakProofs edits the proven state before the tree is built, tweakFixture the fixture the
	// server serves; either may be nil.
	run := func(t *testing.T, consumed, counterExtra, beforeExtra uint64, dropped map[int]bool, tweakProofs func([]znndtest.FixtureProof) []znndtest.FixtureProof, tweakFixture func(*znndtest.Fixture)) ([]ledger.AssignmentEntry, error) {
		t.Helper()
		cursor := definition.ABISettlement.PackVariablePanic(definition.InputSequenceCursorVariableName, consumed, uint64(1))
		counter := definition.ABISettlement.PackVariablePanic(receivedInputCounterVariableName, entries[1].GlobalInputIndex+1+counterExtra)
		before := definition.ABISettlement.PackVariablePanic(receivedInputCounterVariableName, entries[1].GlobalInputIndex+1+beforeExtra-uint64(len(entries)))
		extra := []znndtest.FixtureProof{
			{Height: rh, Key: raw(definition.InputSequenceCursorKey(fx.DomainID)), Result: znndtest.Proof{Value: cursor}},
			{Height: rh, Key: raw(receivedInputCounterKey), Result: znndtest.Proof{Value: counter}},
		}
		tree := trie.NewCompactTree()
		var all []znndtest.FixtureProof
		for i, p := range atR {
			if i == 3 || dropped[i] {
				all = append(all, znndtest.FixtureProof{Height: rh, Key: p.Key})
				continue
			}
			all = append(all, p)
		}
		all = append(all, extra...)
		if tweakProofs != nil {
			all = tweakProofs(all)
		}
		for _, p := range all {
			if len(p.Result.Value) > 0 {
				tree.Insert(pathOf(p.Key), p.Result.Value)
			}
		}
		root := tree.Root()

		alt := fx.DetailedMomentum(t, rh)
		alt.Momentum.StateRoot = root
		alt.Momentum.Hash = alt.Momentum.ComputeHash()

		synth := *fx
		synth.Proofs = nil
		for _, p := range all {
			_, value, proof := tree.ProveByPath(pathOf(p.Key))
			synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
				Height: rh,
				Key:    p.Key,
				Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
			})
		}
		if tweakFixture != nil {
			tweakFixture(&synth)
		}

		// The previous momentum's state holds only the counter before it.
		prevTree := trie.NewCompactTree()
		prevTree.Insert(pathOf(raw(receivedInputCounterKey)), before)
		prevRoot := prevTree.Root()
		prevAlt := fx.DetailedMomentum(t, rh-1)
		prevAlt.Momentum.StateRoot = prevRoot
		prevAlt.Momentum.Hash = prevAlt.Momentum.ComputeHash()
		_, pv, pp := prevTree.ProveByPath(pathOf(raw(receivedInputCounterKey)))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
			Height: rh - 1,
			Key:    raw(receivedInputCounterKey),
			Result: znndtest.Proof{Value: pv, Proof: pp, Root: prevRoot},
		})

		srv := znndtest.NewServer(t, &synth, rh+10)
		srv.SetMomentum(alt)
		srv.SetMomentum(prevAlt)
		r := NewReader(znnd.NewClient(srv.URL))
		return r.Assignment(fx.DomainID, rh, alt.Momentum.Hash, c0)
	}

	t.Run("as built", func(t *testing.T) {
		got, err := run(t, c0+1, 0, 0, nil, nil, nil)
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		// Ordinal c0 is consumed and ordinal c0+1 still has its record, so no
		// head is read.
		want := append([]ledger.AssignmentEntry(nil), entries...)
		want[0].InputChainValueAfter = types.Hash{}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Assignment = %+v, want %+v", got, want)
		}
	})
	t.Run("cursor does not show the ordinal consumed", func(t *testing.T) {
		_, err := run(t, c0, 0, 0, nil, nil, nil)
		mustHaltWith(t, "unconsumed", err, "is absent below the received-input count")
	})
	t.Run("counter one higher", func(t *testing.T) {
		_, err := run(t, c0+1, 1, 1, nil, nil, nil)
		mustHaltWith(t, "counter", err, "but Settlement's receives at this momentum give")
	})
	t.Run("received-input count below the inputs admitted at the momentum", func(t *testing.T) {
		counter := definition.ABISettlement.PackVariablePanic(definition.DomainInputCounterVariableName, c0+1)
		_, err := run(t, c0+1, 0, 0, nil, func(all []znndtest.FixtureProof) []znndtest.FixtureProof {
			all[0].Result.Value = counter
			return all
		}, nil)
		mustHaltWith(t, "count", err, "inputs admitted at this momentum, not the 1")
	})
	t.Run("surviving record names another receive's send at the right global index", func(t *testing.T) {
		record := definition.ABISettlement.PackVariablePanic(definition.DomainInputOrdinalVariableName,
			entries[1].GlobalInputIndex, entries[0].SourceAccountBlockHash, types.Hash{})
		_, err := run(t, c0+1, 0, 0, nil, func(all []znndtest.FixtureProof) []znndtest.FixtureProof {
			all[4].Result.Value = record
			return all
		}, nil)
		mustHaltWith(t, "send", err, "but Settlement's receives at this momentum give")
	})
	dropSend := func(send types.Hash, edit func(map[string]any)) func(*znndtest.Fixture) {
		return func(fx *znndtest.Fixture) {
			var blocks []json.RawMessage
			for _, raw := range fx.AccountBlocks {
				var m map[string]any
				if err := json.Unmarshal(raw, &m); err != nil {
					t.Fatalf("decode fixture account block: %v", err)
				}
				if m["hash"] == send.String() {
					if edit == nil {
						continue
					}
					edit(m)
					raw, _ = json.Marshal(m)
				}
				blocks = append(blocks, raw)
			}
			fx.AccountBlocks = blocks
		}
	}
	t.Run("node lacks a send Settlement received", func(t *testing.T) {
		_, err := run(t, c0+1, 0, 0, nil, nil, dropSend(entries[0].SourceAccountBlockHash, nil))
		mustPlain(t, "missing send", err)
	})
	t.Run("node returns a send that does not hash to its hash", func(t *testing.T) {
		_, err := run(t, c0+1, 0, 0, nil, nil, dropSend(entries[0].SourceAccountBlockHash, func(m map[string]any) {
			m["data"] = "AAAA"
		}))
		mustPlain(t, "altered send", err)
		if !strings.Contains(err.Error(), "content hashes to") {
			t.Fatalf("err = %v, want it to say the block's content hashes to another hash", err)
		}
	})
	t.Run("counter before the momentum disagrees", func(t *testing.T) {
		_, err := run(t, c0+1, 0, 1, nil, nil, nil)
		mustHaltWith(t, "counter change", err, "moved from")
	})
	t.Run("both ordinals consumed", func(t *testing.T) {
		head := definition.ABISettlement.PackVariablePanic(definition.InputChainHeadVariableName, entries[1].InputChainValueAfter)
		got, err := run(t, c0+2, 0, 0, map[int]bool{4: true}, func(all []znndtest.FixtureProof) []znndtest.FixtureProof {
			return append(all, znndtest.FixtureProof{Height: rh, Key: raw(definition.InputChainHeadKey(fx.DomainID)), Result: znndtest.Proof{Value: head}})
		}, nil)
		if err != nil {
			t.Fatalf("Assignment: %v", err)
		}
		// Both ordinals are consumed: ordinal c0 carries no value and the
		// momentum's last ordinal carries the chain head.
		want := append([]ledger.AssignmentEntry(nil), entries...)
		want[0].InputChainValueAfter = types.Hash{}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Assignment = %+v, want %+v", got, want)
		}
	})
}
