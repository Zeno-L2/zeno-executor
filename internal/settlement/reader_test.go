package settlement

import (
	"errors"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/db"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

func newReader(t *testing.T, frontierOffset uint64) (*znndtest.Fixture, *znndtest.Server, *Reader) {
	t.Helper()
	fx := znndtest.Load(t)
	srv := znndtest.NewServer(t, fx, fx.ReadHeight+frontierOffset)
	return fx, srv, NewReader(znnd.NewClient(srv.URL))
}

func mustHalt(t *testing.T, name string, err error) {
	t.Helper()
	if !errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("%s: want an error wrapping ErrHalted, got %v", name, err)
	}
}

func mustPlain(t *testing.T, name string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: want an error, got nil", name)
	}
	if errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("%s: error wraps ErrHalted: %v", name, err)
	}
}

func viewAtRead(t *testing.T, offset uint64) (*znndtest.Fixture, *znndtest.Server, *View) {
	t.Helper()
	fx, srv, r := newReader(t, offset)
	v, err := r.At(fx.ReadHeight)
	if err != nil {
		t.Fatalf("At(%d): %v", fx.ReadHeight, err)
	}
	return fx, srv, v
}

func TestViewTypedReads(t *testing.T) {
	fx, _, v := viewAtRead(t, 10)
	exp := fx.Expected
	d, empty := fx.DomainID, fx.EmptyDomainID

	rec, ok, err := v.DomainRecord(d)
	if err != nil || !ok || !reflect.DeepEqual(*rec, exp.DomainRecord) {
		t.Fatalf("DomainRecord(%d) = %+v, %v, %v; want %+v", d, rec, ok, err, exp.DomainRecord)
	}
	cur, err := v.InputSequenceCursor(d)
	if err != nil || !reflect.DeepEqual(*cur, exp.Cursor) {
		t.Fatalf("InputSequenceCursor = %+v, %v; want %+v", cur, err, exp.Cursor)
	}
	for i := range exp.BatchEntries {
		e, ok, err := v.BatchEntry(d, uint64(i))
		if err != nil || !ok || e.FeeTotal.Cmp(exp.BatchEntries[i].FeeTotal) != 0 {
			t.Fatalf("BatchEntry(%d, %d) = %+v, %v, %v; want %+v", d, i, e, ok, err, exp.BatchEntries[i])
		}
		got, want := *e, exp.BatchEntries[i]
		got.FeeTotal, want.FeeTotal = nil, nil
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("BatchEntry(%d, %d) = %+v; want %+v", d, i, e, exp.BatchEntries[i])
		}
	}
	n, err := v.DomainInputCounter(d)
	if err != nil || n != exp.DomainInputCounter {
		t.Fatalf("DomainInputCounter = %d, %v; want %d", n, err, exp.DomainInputCounter)
	}
	o, ok, err := v.DomainInputOrdinal(d, exp.Ordinal.Ordinal)
	if err != nil || !ok || !reflect.DeepEqual(*o, exp.Ordinal) {
		t.Fatalf("DomainInputOrdinal = %+v, %v, %v; want %+v", o, ok, err, exp.Ordinal)
	}
	ac, ok, err := v.AssetConfig(d, fx.AssetID)
	if err != nil || !ok {
		t.Fatalf("AssetConfig = %+v, %v, %v", ac, ok, err)
	}
	if ac.DomainId != exp.AssetConfig.DomainId || ac.AssetId != exp.AssetConfig.AssetId || ac.MaxBatchWithdrawal.Cmp(exp.AssetConfig.MaxBatchWithdrawal) != 0 {
		t.Fatalf("AssetConfig = %+v, want %+v", ac, exp.AssetConfig)
	}
	gp, err := v.GlobalPauseState()
	if err != nil || gp != exp.GlobalPause {
		t.Fatalf("GlobalPauseState = %+v, %v; want %+v", gp, err, exp.GlobalPause)
	}
	dp, err := v.DomainPauseState(d)
	if err != nil || dp != exp.DomainPause {
		t.Fatalf("DomainPauseState = %+v, %v; want %+v", dp, err, exp.DomainPause)
	}
	m, ok, err := v.ExecutorSetMember(fx.PillarName)
	if err != nil || !ok || !reflect.DeepEqual(*m, exp.ExecutorSetMember) {
		t.Fatalf("ExecutorSetMember = %+v, %v, %v; want %+v", m, ok, err, exp.ExecutorSetMember)
	}

	if _, ok, err := v.DomainRecord(empty); err != nil || ok {
		t.Fatalf("DomainRecord(%d) = %v, %v; want absent", empty, ok, err)
	}
	if _, ok, err := v.BatchEntry(d, 2); err != nil || ok {
		t.Fatalf("BatchEntry(%d, 2) = %v, %v; want absent", d, ok, err)
	}
	if _, ok, err := v.DomainInputOrdinal(d, 0); err != nil || ok {
		t.Fatalf("DomainInputOrdinal(%d, 0) = %v, %v; want absent", d, ok, err)
	}
	if cur, err := v.InputSequenceCursor(empty); err != nil || cur.NextBatchId != 0 || cur.DomainId != empty {
		t.Fatalf("InputSequenceCursor(%d) = %+v, %v; want zero", empty, cur, err)
	}
	if done, err := v.OutboxProcessed(fx.ProcessedOutboxID); err != nil || !done {
		t.Fatalf("OutboxProcessed(processed) = %v, %v; want true", done, err)
	}
	if done, err := v.OutboxProcessed(fx.UnprocessedOutboxID); err != nil || done {
		t.Fatalf("OutboxProcessed(unprocessed) = %v, %v; want false", done, err)
	}
}

func TestViewDetectsTampering(t *testing.T) {
	fx, srv, v := viewAtRead(t, 10)
	present := func() error { _, _, err := v.DomainRecord(fx.DomainID); return err }
	absent := func() error { _, _, err := v.DomainRecord(fx.EmptyDomainID); return err }

	cases := []struct {
		name   string
		tamper func(p *znndtest.Proof)
		read   func() error
	}{
		{"flipped proof byte", func(p *znndtest.Proof) { p.Proof[len(p.Proof)-1] ^= 0x01 }, present},
		{"flipped value byte", func(p *znndtest.Proof) { p.Value[len(p.Value)-1] ^= 0x01 }, present},
		{"changed root", func(p *znndtest.Proof) { p.Root[0] ^= 0x01 }, present},
		{"value cleared on a present key", func(p *znndtest.Proof) { p.Value = nil }, present},
		{"value set on an absent key", func(p *znndtest.Proof) { p.Value = []byte{0x01, 0x02} }, absent},
	}
	for _, tc := range cases {
		srv.TamperProof(tc.tamper)
		mustHalt(t, tc.name, tc.read())
	}

	srv.TamperProof(nil)
	rec, ok, err := v.DomainRecord(fx.DomainID)
	if err != nil || !ok || !reflect.DeepEqual(*rec, fx.Expected.DomainRecord) {
		t.Fatalf("DomainRecord after clearing the tamper = %+v, %v, %v; want %+v", rec, ok, err, fx.Expected.DomainRecord)
	}
}

func TestOutboxProcessedFlagIsProven(t *testing.T) {
	fx, srv, v := viewAtRead(t, 10)
	srv.TamperProof(func(p *znndtest.Proof) { p.Value = nil })
	_, err := v.OutboxProcessed(fx.ProcessedOutboxID)
	mustHalt(t, "processed flag cleared", err)
	srv.TamperProof(func(p *znndtest.Proof) { p.Value = []byte{0x01} })
	_, err = v.OutboxProcessed(fx.UnprocessedOutboxID)
	mustHalt(t, "unprocessed flag set", err)
}

func TestViewPlainErrors(t *testing.T) {
	fx, srv, r := newReader(t, 10)
	v, err := r.At(fx.ReadHeight)
	if err != nil {
		t.Fatalf("At: %v", err)
	}

	srv.SetDown(true)
	_, err = r.At(fx.ReadHeight)
	mustPlain(t, "At while down", err)
	_, _, err = v.DomainRecord(fx.DomainID)
	mustPlain(t, "read while down", err)
	srv.SetDown(false)

	_, err = r.At(1)
	mustPlain(t, "At before the spork", err)

	_, err = r.ConfirmedHeight(fx.ReadHeight + 10)
	mustPlain(t, "ConfirmedHeight at the frontier", err)
	_, err = r.ConfirmedHeight(fx.ReadHeight + 11)
	mustPlain(t, "ConfirmedHeight above the frontier", err)
	if h, err := r.ConfirmedHeight(10); err != nil || h != fx.ReadHeight {
		t.Fatalf("ConfirmedHeight(10) = %d, %v; want %d", h, err, fx.ReadHeight)
	}
}

func TestCheckNode(t *testing.T) {
	fx, srv, r := newReader(t, 3)
	if err := r.CheckNode(3); err != nil {
		t.Fatalf("CheckNode: %v", err)
	}

	srv.SetDown(true)
	mustPlain(t, "CheckNode while down", r.CheckNode(3))
	srv.SetDown(false)

	srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0x01 })
	mustHalt(t, "CheckNode with a tampered root", r.CheckNode(3))
	srv.TamperProof(nil)

	_, _, preSpork := newReader(t, 0)
	mustPlain(t, "CheckNode before the spork", preSpork.CheckNode(fx.ReadHeight-1))
}

// TestPillarActive serves proofs from its own tree, which holds Pillar contract records. It
// builds the View directly at the read height with that tree's root, so no momentum is needed.
func TestPillarActive(t *testing.T) {
	fx := znndtest.Load(t)
	raw := func(name string) []byte {
		return append(append(append([]byte{0x03}, types.PillarContract.Bytes()...), 0x04), definition.GetPillarInfoKey(name)...)
	}
	pillar := func(name string, revoked int64) []byte {
		data, err := definition.ABIPillars.PackVariable("pillarInfo",
			name, types.Address{0x01}, types.Address{0x02}, types.Address{0x03}, big.NewInt(1), int64(1), revoked, uint8(0), uint8(0), uint8(0))
		if err != nil {
			t.Fatalf("PackVariable: %v", err)
		}
		return data
	}
	leaves := map[string][]byte{
		"active":  pillar("active", 0),
		"revoked": pillar("revoked", 5),
		"garbage": {0xde, 0xad},
	}
	pathOf := func(name string) trie.Path { return trie.Path(types.NewHash(raw(name))) }
	tree := trie.NewCompactTree()
	for name, v := range leaves {
		tree.Insert(pathOf(name), v)
	}
	root := tree.Root()

	synth := *fx
	synth.Proofs = nil
	for _, name := range []string{"active", "revoked", "garbage", "absent"} {
		_, value, proof := tree.ProveByPath(pathOf(name))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
			Height: fx.ReadHeight,
			Key:    raw(name),
			Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
		})
	}
	if present, _, _ := tree.ProveByPath(pathOf("absent")); present {
		t.Fatal("the absent name is present in the synthetic tree")
	}

	srv := znndtest.NewServer(t, &synth, fx.ReadHeight+10)
	v := &View{Height: fx.ReadHeight, c: znnd.NewClient(srv.URL), root: root}

	if ok, err := v.PillarActive("active"); err != nil || !ok {
		t.Fatalf("PillarActive(active) = %v, %v; want true", ok, err)
	}
	if ok, err := v.PillarActive("revoked"); err != nil || ok {
		t.Fatalf("PillarActive(revoked) = %v, %v; want false", ok, err)
	}
	if ok, err := v.PillarActive("absent"); err != nil || ok {
		t.Fatalf("PillarActive(absent) = %v, %v; want false with no error", ok, err)
	}
	_, err := v.PillarActive("garbage")
	mustHalt(t, "PillarActive(garbage)", err)
}

// TestReleaseQueueMeta serves proofs from its own tree, as
// TestPillarActive does.
func TestReleaseQueueMeta(t *testing.T) {
	fx := znndtest.Load(t)
	raw := func(domainID uint32) []byte {
		return append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), definition.ReleaseQueueMetaKey(domainID)...)
	}
	meta, err := definition.ABISettlement.PackVariable(definition.ReleaseQueueMetaVariableName, uint64(2), uint64(5))
	if err != nil {
		t.Fatalf("PackVariable: %v", err)
	}
	const present, absent, garbage = 1, 2, 3
	leaves := map[uint32][]byte{present: meta, garbage: {0xde, 0xad}}
	pathOf := func(d uint32) trie.Path { return trie.Path(types.NewHash(raw(d))) }
	tree := trie.NewCompactTree()
	for d, v := range leaves {
		tree.Insert(pathOf(d), v)
	}
	root := tree.Root()

	synth := *fx
	synth.Proofs = nil
	for _, d := range []uint32{present, absent, garbage} {
		_, value, proof := tree.ProveByPath(pathOf(d))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
			Height: fx.ReadHeight,
			Key:    raw(d),
			Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
		})
	}
	srv := znndtest.NewServer(t, &synth, fx.ReadHeight+10)
	v := &View{Height: fx.ReadHeight, c: znnd.NewClient(srv.URL), root: root}

	m, err := v.ReleaseQueueMeta(present)
	if err != nil || m.DomainId != present || m.Head != 2 || m.Tail != 5 {
		t.Fatalf("ReleaseQueueMeta(present) = %+v, %v; want domain 1, head 2, tail 5", m, err)
	}
	m, err = v.ReleaseQueueMeta(absent)
	if err != nil || m.DomainId != absent || m.Head != 0 || m.Tail != 0 {
		t.Fatalf("ReleaseQueueMeta(absent) = %+v, %v; want zeros with domain 2", m, err)
	}
	_, err = v.ReleaseQueueMeta(garbage)
	mustHalt(t, "ReleaseQueueMeta(garbage)", err)
}

// TestPeripheryConfig serves proofs from its own trees, as
// TestReleaseQueueMeta does, one tree per case.
func TestPeripheryConfig(t *testing.T) {
	fx := znndtest.Load(t)
	raw := append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), peripheryConfigKey...)

	mem := db.DisableNotFound(db.NewMemDB())
	want := &definition.PeripheryConfig{ZnnPerByteOfPayload: big.NewInt(3), ZnnPerByteOfState: big.NewInt(4), FallbackDelay: 180}
	if err := want.Save(mem); err != nil {
		t.Fatalf("Save: %v", err)
	}
	stored, err := mem.Get(peripheryConfigKey)
	if err != nil || len(stored) == 0 {
		t.Fatalf("go-zenon stores nothing under the local peripheryConfigKey: %v", err)
	}

	view := func(leaf []byte) *View {
		path := trie.Path(types.NewHash(raw))
		tree := trie.NewCompactTree()
		if leaf != nil {
			tree.Insert(path, leaf)
		}
		root := tree.Root()
		_, value, proof := tree.ProveByPath(path)
		synth := *fx
		synth.Proofs = []znndtest.FixtureProof{{
			Height: fx.ReadHeight,
			Key:    raw,
			Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
		}}
		srv := znndtest.NewServer(t, &synth, fx.ReadHeight+10)
		return &View{Height: fx.ReadHeight, c: znnd.NewClient(srv.URL), root: root}
	}

	c, ok, err := view(stored).PeripheryConfig()
	if err != nil || !ok || c.ZnnPerByteOfPayload.Cmp(big.NewInt(3)) != 0 || c.ZnnPerByteOfState.Cmp(big.NewInt(4)) != 0 || c.FallbackDelay != 180 {
		t.Fatalf("PeripheryConfig(stored) = %+v, %v, %v; want payload 3, state 4, delay 180", c, ok, err)
	}
	if c, ok, err := view(nil).PeripheryConfig(); err != nil || ok || c != nil {
		t.Fatalf("PeripheryConfig(absent) = %+v, %v, %v; want nil, false, nil", c, ok, err)
	}
	_, _, err = view([]byte{0xde, 0xad}).PeripheryConfig()
	mustHalt(t, "PeripheryConfig(garbage)", err)
}

// TestInputChainHead serves proofs from its own tree, as
// TestReleaseQueueMeta does.
func TestInputChainHead(t *testing.T) {
	fx := znndtest.Load(t)
	raw := func(domainID uint32) []byte {
		return append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), definition.InputChainHeadKey(domainID)...)
	}
	var want types.Hash
	for i := range want {
		want[i] = 0x5A
	}
	head, err := definition.ABISettlement.PackVariable(definition.InputChainHeadVariableName, want)
	if err != nil {
		t.Fatalf("PackVariable: %v", err)
	}
	pathOf := func(d uint32) trie.Path { return trie.Path(types.NewHash(raw(d))) }
	tree := trie.NewCompactTree()
	tree.Insert(pathOf(fx.DomainID), head)
	root := tree.Root()

	synth := *fx
	synth.Proofs = nil
	for _, d := range []uint32{fx.DomainID, fx.EmptyDomainID} {
		_, value, proof := tree.ProveByPath(pathOf(d))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{
			Height: fx.ReadHeight,
			Key:    raw(d),
			Result: znndtest.Proof{Value: value, Proof: proof, Root: root},
		})
	}
	srv := znndtest.NewServer(t, &synth, fx.ReadHeight+10)
	v := &View{Height: fx.ReadHeight, c: znnd.NewClient(srv.URL), root: root}

	if got, err := v.InputChainHead(fx.DomainID); err != nil || got != want {
		t.Fatalf("InputChainHead(domain) = %x, %v; want %x", got, err, want)
	}
	if got, err := v.InputChainHead(fx.EmptyDomainID); err != nil || got != (types.Hash{}) {
		t.Fatalf("InputChainHead(empty domain) = %x, %v; want the zero hash", got, err)
	}
}

func TestViewMomentum(t *testing.T) {
	fx, srv, v := viewAtRead(t, 10)
	ms, err := znnd.NewClient(srv.URL).DetailedMomentumsByHeight(fx.ReadHeight, 1)
	if err != nil || len(ms) != 1 || ms[0].Momentum == nil {
		t.Fatalf("DetailedMomentumsByHeight(%d) = %v, %v", fx.ReadHeight, ms, err)
	}
	want := ms[0].Momentum.TimestampUnix
	if want == 0 {
		t.Fatal("the fixture momentum has a zero time, so the test would not tell a missing time from a read one")
	}
	h, ts, hash := v.Momentum()
	if h != fx.ReadHeight || ts != want {
		t.Fatalf("Momentum() = %d, %d; want %d, %d", h, ts, fx.ReadHeight, want)
	}
	if hash != ms[0].Momentum.Hash || hash == (types.Hash{}) {
		t.Fatalf("Momentum() hash = %s; want the non-zero momentum hash %s", hash, ms[0].Momentum.Hash)
	}
}

func TestReceivedInputCounterNames(t *testing.T) {
	mem := db.NewMemDB()
	if err := (&definition.ReceivedInputCounter{Count: 7}).Save(mem); err != nil {
		t.Fatalf("Save: %v", err)
	}
	data, err := mem.Get(receivedInputCounterKey)
	if err != nil || len(data) == 0 {
		t.Fatalf("Get(receivedInputCounterKey) = %x, %v, want the saved counter", data, err)
	}
	c := new(definition.ReceivedInputCounter)
	if err := definition.ABISettlement.UnpackVariable(c, receivedInputCounterVariableName, data); err != nil {
		t.Fatalf("UnpackVariable: %v", err)
	}
	if c.Count != 7 {
		t.Fatalf("Count = %d, want 7", c.Count)
	}
}

// chunkedState is a record for (domain, caller, payload) and the
// chunk entries 0 and 1 of its attempt, as go-zenon stores them.
type chunkedState struct {
	rec    definition.ChunkedInputRecord
	chunks []definition.ChunkedInputChunk
	mem    db.DB
}

func newChunkedState(t *testing.T, domainID uint32) chunkedState {
	t.Helper()
	rk := definition.ChunkedInputRecordKey{DomainId: domainID, Caller: types.Address{0xAA, 0x01}, PayloadHash: types.Hash{0x31}}
	s := chunkedState{
		rec: definition.ChunkedInputRecord{
			ChunkedInputRecordKey: rk,
			TargetContract:        types.Hash{0x32},
			PlasmaLimit:           777,
			TotalSize:             4242,
			ChunkCount:            2,
			StartHeight:           91,
			ReceivedCount:         2,
		},
		mem: db.NewMemDB(),
	}
	for i := uint32(0); i < 2; i++ {
		s.chunks = append(s.chunks, definition.ChunkedInputChunk{
			ChunkedInputChunkKey: definition.ChunkedInputChunkKey{ChunkedInputRecordKey: rk, StartHeight: 91, ChunkIndex: i},
			ChunkHash:            types.Hash{0x40 + byte(i)},
		})
	}
	if err := s.rec.Save(s.mem); err != nil {
		t.Fatalf("Save record: %v", err)
	}
	for i := range s.chunks {
		if err := s.chunks[i].Save(s.mem); err != nil {
			t.Fatalf("Save chunk: %v", err)
		}
	}
	return s
}

func TestChunkedInputNames(t *testing.T) {
	s := newChunkedState(t, 1)
	data, err := s.mem.Get(s.rec.Key())
	if err != nil || len(data) == 0 {
		t.Fatalf("Get(record key) = %x, %v; want the saved record", data, err)
	}
	var rec definition.ChunkedInputRecord
	if err := definition.ABISettlement.UnpackVariable(&rec, chunkedInputRecordVariableName, data); err != nil {
		t.Fatalf("UnpackVariable record: %v", err)
	}
	rec.ChunkedInputRecordKey = s.rec.ChunkedInputRecordKey
	if !reflect.DeepEqual(rec, s.rec) {
		t.Fatalf("record = %+v, want %+v", rec, s.rec)
	}
	for _, want := range s.chunks {
		data, err := s.mem.Get(want.Key())
		if err != nil || len(data) == 0 {
			t.Fatalf("Get(chunk key %d) = %x, %v; want the saved chunk", want.ChunkIndex, data, err)
		}
		var c definition.ChunkedInputChunk
		if err := definition.ABISettlement.UnpackVariable(&c, chunkedInputChunkVariableName, data); err != nil {
			t.Fatalf("UnpackVariable chunk: %v", err)
		}
		if c.ChunkHash != want.ChunkHash {
			t.Fatalf("chunk %d hash = %s, want %s", want.ChunkIndex, c.ChunkHash, want.ChunkHash)
		}
	}
}

// settlementRaw is the raw storage key of a Settlement storage key.
func settlementRaw(key []byte) []byte {
	return append(append(append([]byte{0x03}, types.SettlementContract.Bytes()...), 0x04), key...)
}

// serveTree serves proofs for every key of values (and absence proofs
// for the keys of absent) from one synthetic tree, at height, under a
// fixture that holds no other proof. It returns the tree's root.
func serveTree(fx *znndtest.Fixture, height uint64, values map[string][]byte, absent [][]byte) (*znndtest.Fixture, types.Hash) {
	pathOf := func(raw []byte) trie.Path { return trie.Path(types.NewHash(raw)) }
	tree := trie.NewCompactTree()
	for k, v := range values {
		tree.Insert(pathOf([]byte(k)), v)
	}
	root := tree.Root()
	synth := *fx
	synth.Proofs = nil
	prove := func(raw []byte) {
		_, value, proof := tree.ProveByPath(pathOf(raw))
		synth.Proofs = append(synth.Proofs, znndtest.FixtureProof{Height: height, Key: raw, Result: znndtest.Proof{Value: value, Proof: proof, Root: root}})
	}
	for k := range values {
		prove([]byte(k))
	}
	for _, k := range absent {
		prove(k)
	}
	return &synth, root
}

// chunkedValues returns the raw tree entries for s: its record and chunks.
func chunkedValues(t *testing.T, s chunkedState) map[string][]byte {
	t.Helper()
	values := map[string][]byte{}
	for _, key := range [][]byte{s.rec.Key(), s.chunks[0].Key(), s.chunks[1].Key()} {
		v, err := s.mem.Get(key)
		if err != nil || len(v) == 0 {
			t.Fatalf("memdb value for %x: %x, %v", key, v, err)
		}
		values[string(settlementRaw(key))] = v
	}
	return values
}

func TestChunkedInputReads(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	s := newChunkedState(t, fx.DomainID)

	otherRec := definition.ChunkedInputRecordKey{DomainId: s.rec.DomainId, Caller: s.rec.Caller, PayloadHash: types.Hash{0x77}}
	third := s.chunks[0].ChunkedInputChunkKey
	third.ChunkIndex = 2
	synth, root := serveTree(fx, rh, chunkedValues(t, s), [][]byte{settlementRaw(otherRec.Key()), settlementRaw(third.Key())})
	srv := znndtest.NewServer(t, synth, rh+10)
	v := &View{Height: rh, c: znnd.NewClient(srv.URL), root: root}

	rec, ok, err := v.ChunkedInputRecord(s.rec.DomainId, s.rec.Caller, s.rec.PayloadHash)
	if err != nil || !ok || !reflect.DeepEqual(*rec, s.rec) {
		t.Fatalf("ChunkedInputRecord = %+v, %v, %v; want %+v", rec, ok, err, s.rec)
	}
	for _, want := range s.chunks {
		h, ok, err := v.ChunkedInputChunk(want.ChunkedInputChunkKey)
		if err != nil || !ok || h != want.ChunkHash {
			t.Fatalf("ChunkedInputChunk(%d) = %s, %v, %v; want %s", want.ChunkIndex, h, ok, err, want.ChunkHash)
		}
	}
	if h, ok, err := v.ChunkedInputChunk(third); err != nil || ok || h != (types.Hash{}) {
		t.Fatalf("ChunkedInputChunk(index 2) = %s, %v, %v; want absent", h, ok, err)
	}
	if rec, ok, err := v.ChunkedInputRecord(otherRec.DomainId, otherRec.Caller, otherRec.PayloadHash); err != nil || ok || rec != nil {
		t.Fatalf("ChunkedInputRecord(other payload) = %+v, %v, %v; want absent", rec, ok, err)
	}
}

func TestChunkedInputReadsDetectTampering(t *testing.T) {
	fx := znndtest.Load(t)
	rh := fx.Assignment.ReceiveHeight
	s := newChunkedState(t, fx.DomainID)
	synth, root := serveTree(fx, rh, chunkedValues(t, s), nil)
	srv := znndtest.NewServer(t, synth, rh+10)
	v := &View{Height: rh, c: znnd.NewClient(srv.URL), root: root}
	srv.TamperProof(func(p *znndtest.Proof) { p.Value = append([]byte(nil), p.Value...); p.Value[len(p.Value)-1] ^= 1 })

	_, _, err := v.ChunkedInputRecord(s.rec.DomainId, s.rec.Caller, s.rec.PayloadHash)
	mustHalt(t, "tampered record value", err)
	_, _, err = v.ChunkedInputChunk(s.chunks[0].ChunkedInputChunkKey)
	mustHalt(t, "tampered chunk value", err)
}

func TestParentView(t *testing.T) {
	fx := znndtest.Load(t)
	R := fx.Assignment.ReceiveHeight
	// Precondition: the fixture holds momentum R-1.
	if fx.DetailedMomentum(t, R-1) == nil {
		t.Fatalf("fixture has no momentum at %d", R-1)
	}
	s := newChunkedState(t, fx.DomainID)
	synth, root := serveTree(fx, R-1, chunkedValues(t, s), nil)

	build := func(t *testing.T, mutateAlt func(*nom.DetailedMomentum)) (*znndtest.Server, *Reader, *nom.DetailedMomentum, *nom.Momentum) {
		t.Helper()
		alt := fx.DetailedMomentum(t, R-1)
		alt.Momentum.StateRoot = root
		if mutateAlt != nil {
			mutateAlt(alt)
		}
		alt.Momentum.Hash = alt.Momentum.ComputeHash()
		srv := znndtest.NewServer(t, synth, R+10)
		srv.SetMomentum(alt)
		m := fx.DetailedMomentum(t, R).Momentum
		m.PreviousHash = alt.Momentum.Hash
		return srv, NewReader(znnd.NewClient(srv.URL)), alt, m
	}

	t.Run("linked momentum gives a view that reads the record", func(t *testing.T) {
		_, r, alt, m := build(t, nil)
		v, guard, err := r.parentView(m)
		if err != nil {
			t.Fatalf("parentView: %v", err)
		}
		if h, _, hash := v.Momentum(); h != R-1 || hash != alt.Momentum.Hash {
			t.Fatalf("view at %d with hash %s, want %d and %s", h, hash, R-1, alt.Momentum.Hash)
		}
		rec, ok, err := v.ChunkedInputRecord(s.rec.DomainId, s.rec.Caller, s.rec.PayloadHash)
		if err = guard(err); err != nil || !ok || !reflect.DeepEqual(*rec, s.rec) {
			t.Fatalf("ChunkedInputRecord = %+v, %v, %v; want %+v", rec, ok, err, s.rec)
		}
	})

	t.Run("wrong link is a plain error", func(t *testing.T) {
		_, r, _, m := build(t, nil)
		m.PreviousHash = types.Hash{0x09}
		_, _, err := r.parentView(m)
		mustPlain(t, "wrong link", err)
		if !strings.Contains(err.Error(), "does not link") {
			t.Fatalf("error %q lacks %q", err, "does not link")
		}
	})

	t.Run("momentum before the state root version halts", func(t *testing.T) {
		_, r, _, m := build(t, func(alt *nom.DetailedMomentum) { alt.Momentum.Version = nom.StateRootMomentumVersion - 1 })
		_, _, err := r.parentView(m)
		mustHalt(t, "pre-StateRoot", err)
	})

	t.Run("proof halt while R-1 is unchanged stays a halt", func(t *testing.T) {
		srv, r, _, m := build(t, nil)
		_, guard, err := r.parentView(m)
		if err != nil {
			t.Fatalf("parentView: %v", err)
		}
		srv.TamperProof(func(p *znndtest.Proof) { p.Root = types.Hash{0x05} })
		v, _, _ := r.parentView(m)
		_, _, rerr := v.ChunkedInputRecord(s.rec.DomainId, s.rec.Caller, s.rec.PayloadHash)
		mustHalt(t, "tampered root", guard(rerr))
	})

	t.Run("proof halt while R-1 changed is a plain error", func(t *testing.T) {
		srv, r, _, m := build(t, nil)
		other := fx.DetailedMomentum(t, R-1)
		other.Momentum.StateRoot = types.Hash{0x06}
		other.Momentum.Hash = other.Momentum.ComputeHash()
		srv.TamperProof(func(p *znndtest.Proof) {
			srv.SetMomentum(other)
			p.Root = other.Momentum.StateRoot
		})
		v, guard, err := r.parentView(m)
		if err != nil {
			t.Fatalf("parentView: %v", err)
		}
		_, _, rerr := v.ChunkedInputRecord(s.rec.DomainId, s.rec.Caller, s.rec.PayloadHash)
		err = guard(rerr)
		mustPlain(t, "R-1 changed", err)
		if !strings.Contains(err.Error(), "changed during the read") {
			t.Fatalf("error %q lacks %q", err, "changed during the read")
		}
	})
}

// TestViewProofHaltWhileTheMomentumChanged covers a proof read that
// fails against a header the node has since replaced: the node serves a
// different momentum at the view's height by the time the proof is
// read, so the failure is endpoint skew, not a consistency fault.
func TestViewProofHaltWhileTheMomentumChanged(t *testing.T) {
	skew := func(t *testing.T) (*znndtest.Fixture, *Reader) {
		t.Helper()
		fx, srv, r := newReader(t, 10)
		other := fx.DetailedMomentum(t, fx.ReadHeight)
		other.Momentum.StateRoot = types.Hash{0x06}
		other.Momentum.Hash = other.Momentum.ComputeHash()
		srv.TamperProof(func(p *znndtest.Proof) {
			srv.SetMomentum(other)
			p.Root = other.Momentum.StateRoot
		})
		return fx, r
	}
	wantChanged := func(t *testing.T, err error) {
		t.Helper()
		mustPlain(t, "momentum changed", err)
		if !strings.Contains(err.Error(), "changed during the read") {
			t.Fatalf("error %q lacks %q", err, "changed during the read")
		}
	}

	t.Run("a view read", func(t *testing.T) {
		fx, r := skew(t)
		v, err := r.At(fx.ReadHeight)
		if err != nil {
			t.Fatalf("At: %v", err)
		}
		_, _, err = v.DomainRecord(fx.DomainID)
		wantChanged(t, err)
	})

	t.Run("the anchor source", func(t *testing.T) {
		fx, r := skew(t)
		_, err := NewAnchorSource(r, 10).Domain(fx.DomainID)
		wantChanged(t, err)
	})
}

func TestAtBeforeStateRootSpork(t *testing.T) {
	fx := znndtest.Load(t)
	_, r := newAssignmentReader(t, fx)
	_, err := r.At(fx.Assignment.PreStateRootEmptyHeight)
	if !errors.Is(err, ErrNoStateRoot) || !strings.Contains(err.Error(), "StateRootSpork is not active") {
		t.Fatalf("At before the spork = %v; want ErrNoStateRoot naming the spork", err)
	}
	if _, err := r.At(fx.ReadHeight); err != nil {
		t.Fatalf("At(ReadHeight) = %v; want no error", err)
	}
}
