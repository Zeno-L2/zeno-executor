package settlement

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"github.com/zenon-network/go-zenon/vm/embedded/implementation"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
	"github.com/Zeno-L2/zeno-executor/internal/znnd"
	"github.com/Zeno-L2/zeno-executor/internal/znnd/znndtest"
)

type fakeBatches struct {
	cur     definition.InputSequenceCursor
	entries map[uint64]*definition.BatchEntry
	curErr  error
	// ordinals and ordErr feed DomainInputOrdinal.
	ordinals map[uint64]*definition.DomainInputOrdinal
	ordErr   error
	entryErr error // BatchEntry's error
	// entryReads counts BatchEntry calls.
	entryReads int
}

func (f *fakeBatches) InputSequenceCursor(uint32) (*definition.InputSequenceCursor, error) {
	if f.curErr != nil {
		return nil, f.curErr
	}
	c := f.cur
	return &c, nil
}

func (f *fakeBatches) DomainInputOrdinal(_ uint32, o uint64) (*definition.DomainInputOrdinal, bool, error) {
	d, ok := f.ordinals[o]
	return d, ok, f.ordErr
}

func (f *fakeBatches) BatchEntry(_ uint32, b uint64) (*definition.BatchEntry, bool, error) {
	f.entryReads++
	e, ok := f.entries[b]
	return e, ok, f.entryErr
}

const anchorHeight = 100

// batch builds an entry that is finalized at anchorHeight when final is true.
func batch(id uint64, final bool) *definition.BatchEntry {
	e := &definition.BatchEntry{
		PostStateRoot: types.Hash{byte(id + 1)},
		LastInputSeq:  id * 10,
	}
	e.BatchId = id
	if final {
		e.FinalizeAtHeight = anchorHeight
	} else {
		e.FinalizeAtHeight = anchorHeight + 1
	}
	return e
}

func TestSettledWalk(t *testing.T) {
	cases := []struct {
		name    string
		next    uint64
		final   []bool // finality by batch id; its length is the number of stored entries
		wantOK  bool
		wantIdx uint64
		// start is the count of leading finalized batches the caller knows, and wantKnown the
		// count settled reports.
		start     uint64
		wantKnown uint64
	}{
		{name: "no batches"},
		{name: "batch 0 unfinalized", next: 1, final: []bool{false}},
		{name: "0 and 1 finalized, 2 not", next: 3, final: []bool{true, true, false}, wantOK: true, wantIdx: 1, wantKnown: 2},
		{name: "1 finalized, 0 not", next: 2, final: []bool{false, true}},
		{name: "0 finalized, 1 not, 2 finalized", next: 3, final: []bool{true, false, true}, wantOK: true, wantIdx: 0, wantKnown: 1},
		{name: "0 and 1 finalized, 2 and 3 not", next: 4, final: []bool{true, true, false, false}, wantOK: true, wantIdx: 1, wantKnown: 2},
		{name: "0 to 2 finalized, 3 not", next: 4, final: []bool{true, true, true, false}, wantOK: true, wantIdx: 2, wantKnown: 3},
		{name: "start 2, 0 and 1 finalized, 2 and 3 not", next: 4, final: []bool{true, true, false, false}, start: 2, wantOK: true, wantIdx: 1, wantKnown: 2},
		{name: "start 2, 0 to 2 finalized, 3 not", next: 4, final: []bool{true, true, true, false}, start: 2, wantOK: true, wantIdx: 2, wantKnown: 3},
	}
	for _, tc := range cases {
		f := &fakeBatches{
			cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: tc.next},
			entries: map[uint64]*definition.BatchEntry{},
		}
		for i, fin := range tc.final {
			f.entries[uint64(i)] = batch(uint64(i), fin)
		}
		got, known, err := settled(f, anchorHeight, 1, tc.start)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if known != tc.wantKnown {
			t.Fatalf("%s: known = %d, want %d", tc.name, known, tc.wantKnown)
		}
		if got.HaveAnchor != tc.wantOK {
			t.Fatalf("%s: HaveAnchor = %v, want %v", tc.name, got.HaveAnchor, tc.wantOK)
		}
		if got.NextBatchID != tc.next {
			t.Fatalf("%s: NextBatchID = %d, want %d", tc.name, got.NextBatchID, tc.next)
		}
		if got.HaveAnchor {
			want := batch(tc.wantIdx, true)
			if got.Anchor.PostStateRoot != want.PostStateRoot || got.Anchor.LastInputSeq != want.LastInputSeq {
				t.Fatalf("%s: anchor = %+v, want batch %d", tc.name, got.Anchor, tc.wantIdx)
			}
		}
	}
}

func TestSettledFloor(t *testing.T) {
	h := uint64(constants.WithdrawalDelayMax) + 1000
	f := &fakeBatches{
		cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: 1000},
		entries: map[uint64]*definition.BatchEntry{},
	}
	for b := uint64(990); b < 1000; b++ {
		e := batch(b, true)
		switch {
		case b < 995:
			e.SubmittedAtHeight, e.FinalizeAtHeight = 1000, h
		case b < 997:
			e.SubmittedAtHeight, e.FinalizeAtHeight = 1001, h
		default:
			e.SubmittedAtHeight, e.FinalizeAtHeight = 1001, h+1
		}
		f.entries[b] = e
	}
	got, known, err := settled(f, h, 1, 0)
	if err != nil {
		t.Fatalf("settled: %v", err)
	}
	want := batch(996, true)
	if !got.HaveAnchor || got.Anchor.PostStateRoot != want.PostStateRoot || got.Anchor.LastInputSeq != want.LastInputSeq {
		t.Fatalf("anchor = %+v, want batch 996", got.Anchor)
	}
	if known != 997 || got.NextBatchID != 1000 {
		t.Fatalf("known = %d, NextBatchID = %d, want 997 and 1000", known, got.NextBatchID)
	}
	if f.entryReads != 9 {
		t.Fatalf("entryReads = %d, want 9", f.entryReads)
	}
}

// The floor walk reads the batches accepted in the last WithdrawalDelayMax heights, so the
// reads do not grow with nextBatchId.
func TestSettledFloorReadsIndependentOfBatchCount(t *testing.T) {
	h := uint64(constants.WithdrawalDelayMax) + 1000
	for _, next := range []uint64{5, 1000, 1_000_000} {
		f := &fakeBatches{
			cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: next},
			entries: map[uint64]*definition.BatchEntry{},
		}
		for b := next - 5; b < next; b++ {
			e := batch(b, true)
			switch {
			case b < next-2:
				e.SubmittedAtHeight, e.FinalizeAtHeight = 1000, h
			default:
				e.SubmittedAtHeight, e.FinalizeAtHeight = 1001, h+1
			}
			f.entries[b] = e
		}
		got, known, err := settled(f, h, 1, 0)
		if err != nil {
			t.Fatalf("next %d: %v", next, err)
		}
		want := batch(next-3, true)
		if !got.HaveAnchor || got.Anchor.PostStateRoot != want.PostStateRoot || known != next-2 {
			t.Fatalf("next %d: anchor = %+v, known = %d, want batch %d and %d", next, got.Anchor, known, next-3, next-2)
		}
		if f.entryReads != 4 {
			t.Fatalf("next %d: entryReads = %d, want 4", next, f.entryReads)
		}
	}
}

// A walk that starts from a known prefix reads the entry below it, the batches finalized since
// and the first batch that is not.
func TestSettledStartReadsOnlyNewBatches(t *testing.T) {
	f := &fakeBatches{
		cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: 6},
		entries: map[uint64]*definition.BatchEntry{},
	}
	for b := uint64(0); b < 6; b++ {
		f.entries[b] = batch(b, b < 4)
	}
	got, known, err := settled(f, anchorHeight, 1, 3)
	if err != nil {
		t.Fatalf("settled: %v", err)
	}
	if want := batch(3, true); !got.HaveAnchor || got.Anchor.PostStateRoot != want.PostStateRoot || known != 4 {
		t.Fatalf("anchor = %+v, known = %d, want batch 3 and 4", got.Anchor, known)
	}
	if f.entryReads != 3 {
		t.Fatalf("entryReads = %d, want 3 (entries 2, 3 and 4)", f.entryReads)
	}
}

func TestSettledStartFallback(t *testing.T) {
	f := &fakeBatches{
		cur: definition.InputSequenceCursor{DomainId: 1, NextBatchId: 4},
		entries: map[uint64]*definition.BatchEntry{
			0: batch(0, true), 1: batch(1, true), 2: batch(2, false), 3: batch(3, false),
		},
	}
	want := batch(1, true)
	for _, start := range []uint64{0, 3, 9} {
		got, known, err := settled(f, anchorHeight, 1, start)
		if err != nil {
			t.Fatalf("start %d: %v", start, err)
		}
		if !got.HaveAnchor || got.Anchor.PostStateRoot != want.PostStateRoot || known != 2 {
			t.Fatalf("start %d: anchor = %+v, known = %d, want batch 1 and 2", start, got.Anchor, known)
		}
	}
}

func TestFinalizedPrefix(t *testing.T) {
	p := &finalizedPrefix{known: map[uint32]prefixMark{}}
	if got := p.start(1, 100); got != 0 {
		t.Fatalf("start before record = %d, want 0", got)
	}
	p.record(1, 100, 5)
	for _, c := range []struct {
		domain uint32
		height uint64
		want   uint64
	}{{1, 100, 5}, {1, 120, 5}, {1, 99, 0}, {2, 100, 0}} {
		if got := p.start(c.domain, c.height); got != c.want {
			t.Fatalf("start(%d, %d) = %d, want %d", c.domain, c.height, got, c.want)
		}
	}
	p.record(1, 130, 3)
	if got := p.start(1, 130); got != 5 {
		t.Fatalf("start(1, 130) after a lower count = %d, want 5", got)
	}
}

func TestSettledErrors(t *testing.T) {
	missing := &fakeBatches{
		cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: 2},
		entries: map[uint64]*definition.BatchEntry{0: batch(0, true)},
	}
	if _, _, err := settled(missing, anchorHeight, 1, 0); !errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("missing entry: err = %v, want ErrHalted", err)
	}
	missingBelowStart := &fakeBatches{
		cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: 3},
		entries: map[uint64]*definition.BatchEntry{0: batch(0, true), 2: batch(2, true)},
	}
	if _, _, err := settled(missingBelowStart, anchorHeight, 1, 2); !errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("missing entry at start-1: err = %v, want ErrHalted", err)
	}

	boom := errors.New("cursor read failed")
	if _, _, err := settled(&fakeBatches{curErr: boom}, anchorHeight, 1, 0); err != boom {
		t.Fatalf("cursor error = %v, want it returned unchanged", err)
	}
}

func TestAnchorSourceGolden(t *testing.T) {
	fx := znndtest.Load(t)
	_, srv, r := newReader(t, 10)
	src := NewAnchorSource(r, 10)

	got, err := src.Settled(fx.DomainID)
	if err != nil || !got.HaveAnchor {
		t.Fatalf("Settled(%d) = %+v, %v", fx.DomainID, got, err)
	}
	if again, err := src.Settled(fx.DomainID); err != nil || again != got {
		t.Fatalf("second Settled(%d) = %+v, %v, want %+v", fx.DomainID, again, err, got)
	}
	if known := src.prefix.start(fx.DomainID, math.MaxUint64); known == 0 {
		t.Fatalf("remembered finalized count for domain %d = 0 after a read that found an anchor", fx.DomainID)
	}
	want := fx.Expected.BatchEntries[0]
	if got.Anchor.PostStateRoot != want.PostStateRoot || got.Anchor.LastInputSeq != want.LastInputSeq {
		t.Fatalf("anchor = %+v, want batch 0 (%s, %d)", got.Anchor, want.PostStateRoot, want.LastInputSeq)
	}
	if n, err := src.NextBatchID(fx.DomainID); err != nil || n != got.NextBatchID || n == 0 {
		t.Fatalf("NextBatchID = %d, %v, want Settled's %d", n, err, got.NextBatchID)
	}

	if s, err := src.Settled(fx.EmptyDomainID); err != nil || s.HaveAnchor {
		t.Fatalf("Settled(%d) = %+v, %v; want no anchor", fx.EmptyDomainID, s, err)
	}

	acc, err := src.AcceptedEntries(fx.DomainID, 0, 64)
	if err != nil {
		t.Fatalf("AcceptedEntries: %v", err)
	}
	if acc.NextBatchID != got.NextBatchID || uint64(len(acc.Entries)) != acc.NextBatchID {
		t.Fatalf("AcceptedEntries: nextBatchId %d with %d entries, want %d entries below %d", acc.NextBatchID, len(acc.Entries), got.NextBatchID, got.NextBatchID)
	}
	for _, e := range acc.Entries {
		var w *definition.BatchEntry
		for i := range fx.Expected.BatchEntries {
			if x := &fx.Expected.BatchEntries[i]; x.DomainId == fx.DomainID && x.BatchId == e.BatchId {
				w = x
			}
		}
		if w == nil {
			t.Fatalf("no expected entry for batch %d", e.BatchId)
		}
		if e.ProtocolVersion != w.ProtocolVersion || e.FirstInputSeq != w.FirstInputSeq || e.LastInputSeq != w.LastInputSeq ||
			e.PreStateRoot != w.PreStateRoot || e.PostStateRoot != w.PostStateRoot ||
			e.ReceiptRoot != w.ReceiptRoot || e.OutboxRoot != w.OutboxRoot ||
			e.DaHash != w.DaHash || e.DaMode != w.DaMode || !bytes.Equal(e.AssetFlowSummary, w.AssetFlowSummary) ||
			!bytes.Equal(e.ProofData, w.ProofData) {
			t.Fatalf("batch %d = %+v, want %+v", e.BatchId, e, w)
		}
	}

	d, err := src.Domain(fx.DomainID)
	if err != nil || d.Height != fx.ReadHeight || d.Record == nil {
		t.Fatalf("Domain(%d) = %+v, %v; want the record at height %d", fx.DomainID, d, err, fx.ReadHeight)
	}
	if !bytes.Equal(d.Record.RuntimeConfig, fx.Expected.DomainRecord.RuntimeConfig) {
		t.Fatalf("Domain runtimeConfig = %x, want %x", d.Record.RuntimeConfig, fx.Expected.DomainRecord.RuntimeConfig)
	}
	if d, err := src.Domain(fx.EmptyDomainID); err != nil || d.Record != nil {
		t.Fatalf("Domain(%d) = %+v, %v; want no record", fx.EmptyDomainID, d, err)
	}

	srv.SetDown(true)
	_, err = src.Settled(fx.DomainID)
	mustPlain(t, "down", err)
	_, err = src.Domain(fx.DomainID)
	mustPlain(t, "Domain down", err)
	srv.SetDown(false)

	srv.TamperProof(func(p *znndtest.Proof) { p.Root[0] ^= 0x01 })
	_, err = src.Settled(fx.DomainID)
	mustHalt(t, "tampered root", err)
	_, err = src.Domain(fx.DomainID)
	mustHalt(t, "Domain tampered root", err)
}

func TestAtRejectsAHeaderThatDoesNotHashToItsHash(t *testing.T) {
	fx, srv, r := newReader(t, 10)
	h := fx.ReadHeight

	bad := fx.DetailedMomentum(t, h)
	bad.Momentum.StateRoot = types.Hash{0x07}
	srv.SetMomentum(bad)

	_, err := r.At(h)
	mustPlain(t, "tampered header", err)
	if !strings.Contains(err.Error(), "does not hash to") {
		t.Fatalf("error %q lacks %q", err, "does not hash to")
	}
	_, err = NewAnchorSource(r, 10).Domain(fx.DomainID)
	mustPlain(t, "Domain over a tampered header", err)
}

func TestAcceptedEntry(t *testing.T) {
	f := &fakeBatches{
		cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: 3},
		entries: map[uint64]*definition.BatchEntry{0: batch(0, true), 1: batch(1, true)},
	}

	if e, err := acceptedEntry(f, anchorHeight, 1, 1); err != nil || e != f.entries[1] {
		t.Fatalf("below nextBatchId with an entry: %v, %v, want the entry", e, err)
	}
	if _, err := acceptedEntry(f, anchorHeight, 1, 2); !errors.Is(err, recovery.ErrHalted) {
		t.Fatalf("below nextBatchId with no entry: err = %v, want ErrHalted", err)
	}
	for _, id := range []uint64{3, 4} {
		if _, err := acceptedEntry(f, anchorHeight, 1, id); err == nil || errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("batch %d at or above nextBatchId: err = %v, want a plain error", id, err)
		}
	}
	boom := errors.New("cursor read failed")
	if _, err := acceptedEntry(&fakeBatches{curErr: boom}, anchorHeight, 1, 0); err != boom {
		t.Fatalf("cursor error = %v, want it returned unchanged", err)
	}
}

func TestAcceptedEntries(t *testing.T) {
	const next = 100
	full := func() *fakeBatches {
		f := &fakeBatches{
			cur:     definition.InputSequenceCursor{DomainId: 1, NextBatchId: next},
			entries: map[uint64]*definition.BatchEntry{},
		}
		for i := uint64(0); i < next; i++ {
			f.entries[i] = batch(i, true)
		}
		return f
	}

	cases := []struct {
		name      string
		from      uint64
		wantCount int
		wantReads int
	}{
		{"from 0 stops at max", 0, 64, 64},
		{"from 98 stops at nextBatchId", 98, 2, 2},
		{"from nextBatchId", next, 0, 0},
		{"from above nextBatchId", 150, 0, 0},
	}
	for _, tc := range cases {
		f := full()
		got, err := acceptedEntries(f, anchorHeight, 1, tc.from, 64)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got.Height != anchorHeight || got.NextBatchID != next {
			t.Fatalf("%s: height %d nextBatchId %d, want %d and %d", tc.name, got.Height, got.NextBatchID, anchorHeight, next)
		}
		if len(got.Entries) != tc.wantCount || f.entryReads != tc.wantReads {
			t.Fatalf("%s: %d entries after %d reads, want %d after %d", tc.name, len(got.Entries), f.entryReads, tc.wantCount, tc.wantReads)
		}
		for i, e := range got.Entries {
			if e.BatchId != tc.from+uint64(i) {
				t.Fatalf("%s: entry %d has batchId %d, want %d", tc.name, i, e.BatchId, tc.from+uint64(i))
			}
		}
	}

	t.Run("honours a smaller max", func(t *testing.T) {
		f := full()
		got, err := acceptedEntries(f, anchorHeight, 1, 10, 3)
		if err != nil || len(got.Entries) != 3 || f.entryReads != 3 {
			t.Fatalf("%d entries after %d reads, %v, want 3 after 3", len(got.Entries), f.entryReads, err)
		}
	})

	t.Run("missing entry halts", func(t *testing.T) {
		f := full()
		delete(f.entries, 5)
		if _, err := acceptedEntries(f, anchorHeight, 1, 3, 64); !errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("err = %v, want ErrHalted", err)
		}
	})

	t.Run("read errors are returned unchanged", func(t *testing.T) {
		boom := errors.New("read failed")
		if _, err := acceptedEntries(&fakeBatches{curErr: boom}, anchorHeight, 1, 0, 64); err != boom {
			t.Fatalf("cursor error = %v, want it unchanged", err)
		}
		f := full()
		f.entryErr = boom
		if _, err := acceptedEntries(f, anchorHeight, 1, 0, 64); err != boom {
			t.Fatalf("entry error = %v, want it unchanged", err)
		}
	})
}

func matchingPair() (*definition.BatchEntry, codec.BatchCommitment) {
	c := codec.BatchCommitment{
		Versions: codec.Versions{
			ProtocolVersion: codec.ProtocolVersion,
			OutboxVersion:   codec.OutboxVersion,
			DAModeVersion:   codec.DAModeVersion,
		},
		DomainID:         1,
		BatchID:          2,
		FirstInputSeq:    3,
		LastInputSeq:     4,
		PreStateRoot:     types.Hash{1},
		PostStateRoot:    types.Hash{2},
		ReceiptRoot:      types.Hash{4},
		OutboxRoot:       types.Hash{6},
		DAHash:           types.Hash{7},
		DAMode:           1,
		AssetFlowSummary: codec.AssetFlowSummary{},
		FeeTotal:         codec.U256{30: 0x01, 31: 0x2c},
		ProofData:        []byte{},
	}
	flow, _ := c.AssetFlowSummary.Encode()
	e := &definition.BatchEntry{
		ProtocolVersion:  c.Versions.ProtocolVersion,
		FirstInputSeq:    3,
		LastInputSeq:     4,
		PreStateRoot:     types.Hash{1},
		PostStateRoot:    types.Hash{2},
		ReceiptRoot:      types.Hash{4},
		OutboxRoot:       types.Hash{6},
		DaHash:           types.Hash{7},
		DaMode:           1,
		AssetFlowSummary: flow,
		FeeTotal:         big.NewInt(300),
		ProofData:        []byte{},
	}
	e.DomainId, e.BatchId = 1, 2
	return e, c
}

func TestEntryMatches(t *testing.T) {
	e, c := matchingPair()
	if err := EntryMatches(e, c); err != nil {
		t.Fatalf("equal pair: %v", err)
	}

	skipped := map[string]func(e *definition.BatchEntry){
		"submittedAtHeight": func(e *definition.BatchEntry) { e.SubmittedAtHeight = 9 },
		"executorPillar":    func(e *definition.BatchEntry) { e.ExecutorPillar = "p" },
		"finalizeAtHeight":  func(e *definition.BatchEntry) { e.FinalizeAtHeight = 9 },
		"state":             func(e *definition.BatchEntry) { e.State = 2 },
	}
	for name, mutate := range skipped {
		e, c := matchingPair()
		mutate(e)
		if err := EntryMatches(e, c); err != nil {
			t.Errorf("skipped field %s: %v", name, err)
		}
	}

	compared := map[string]func(e *definition.BatchEntry){
		"protocolVersion": func(e *definition.BatchEntry) { e.ProtocolVersion++ },
		"firstInputSeq":   func(e *definition.BatchEntry) { e.FirstInputSeq++ },
		"lastInputSeq":    func(e *definition.BatchEntry) { e.LastInputSeq++ },
		"preStateRoot":    func(e *definition.BatchEntry) { e.PreStateRoot[0] ^= 1 },
		"postStateRoot":   func(e *definition.BatchEntry) { e.PostStateRoot[0] ^= 1 },
		"receiptRoot":     func(e *definition.BatchEntry) { e.ReceiptRoot[0] ^= 1 },
		"outboxRoot":      func(e *definition.BatchEntry) { e.OutboxRoot[0] ^= 1 },
		"daHash":          func(e *definition.BatchEntry) { e.DaHash[0] ^= 1 },
		"daMode":          func(e *definition.BatchEntry) { e.DaMode++ },
		"assetFlow":       func(e *definition.BatchEntry) { e.AssetFlowSummary = []byte{0xFF} },
		"feeTotal":        func(e *definition.BatchEntry) { e.FeeTotal = big.NewInt(301) },
		"feeTotal nil":    func(e *definition.BatchEntry) { e.FeeTotal = nil },
		"proofData":       func(e *definition.BatchEntry) { e.ProofData = []byte{1} },
	}
	for name, mutate := range compared {
		e, c := matchingPair()
		mutate(e)
		err := EntryMatches(e, c)
		if err == nil {
			t.Errorf("compared field %s: want a mismatch", name)
		} else if errors.Is(err, recovery.ErrHalted) {
			t.Errorf("compared field %s: err wraps ErrHalted", name)
		}
	}
}

func TestEntryMatchesFeeTotalEdges(t *testing.T) {
	t.Run("nil entry fee matches a zero commitment fee", func(t *testing.T) {
		e, c := matchingPair()
		e.FeeTotal = nil
		c.FeeTotal = codec.U256{}
		if err := EntryMatches(e, c); err != nil {
			t.Fatalf("got %v, want a match", err)
		}
	})
	t.Run("full width fee", func(t *testing.T) {
		e, c := matchingPair()
		for i := range c.FeeTotal {
			c.FeeTotal[i] = 0xff
		}
		e.FeeTotal = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
		if err := EntryMatches(e, c); err != nil {
			t.Fatalf("got %v, want a match", err)
		}
	})
}

// settlementValidates packs c into a SubmitBatch send from c's
// executor and runs go-zenon's own send validation on it, which
// decodes the commitment with Settlement's decoder.
func settlementValidates(t *testing.T, c codec.BatchCommitment) error {
	t.Helper()
	enc, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return validateSubmit(t, enc, c.ExecutorID)
}

// validateSubmit packs commitment into a SubmitBatch send from sender
// and runs go-zenon's send validation on it.
func validateSubmit(t *testing.T, commitment []byte, sender types.Address) error {
	t.Helper()
	data, err := definition.ABISettlement.PackMethod(definition.SettlementSubmitBatchMethodName, commitment)
	if err != nil {
		t.Fatalf("PackMethod: %v", err)
	}
	method := &implementation.SettlementSubmitBatchMethod{MethodName: definition.SettlementSubmitBatchMethodName}
	return method.ValidateSendBlock(&nom.AccountBlock{Address: sender, Amount: big.NewInt(0), Data: data})
}

// phase1CommitmentHex is a protocol_version 1 commitment, in the
// nine-version-field layout with the input and event roots.
const phase1CommitmentHex = "00010001000100010001000100010001000100000001000000000000006400000000000000000000000000000005010101010101010101010101010101010101010101010101010101010101010102020202020202020202020202020202020202020202020202020202020202020303030303030303030303030303030303030303030303030303030303030303040404040404040404040404040404040404040404040404040404040404040405050505050505050505050505050505050505050505050505050505050505050606060606060606060606060606060606060606060606060606060606060606070707070707070707070707070707070707070707070707070707070707070700eeee0000000000000000000000000000000000000000000000003039000000020000000000000000000000000000000000000000000004066318c6318c6318c6000000000000000000000000000000000000000000000000000000000000000a00000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000014e66318c6318c6318c60000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000200000000"

func TestCommitmentPassesSettlementValidation(t *testing.T) {
	var executor types.Address
	executor[0], executor[1] = 0xee, 0xee
	fill := func(b byte) types.Hash {
		var h types.Hash
		for i := range h {
			h[i] = b
		}
		return h
	}
	asset := codec.AssetIDFromZTS(types.ZnnTokenStandard)
	c := codec.BatchCommitment{
		Versions: codec.Versions{
			ProtocolVersion: codec.ProtocolVersion,
			OutboxVersion:   codec.OutboxVersion,
			DAModeVersion:   codec.DAModeVersion,
		},
		DomainID:      1,
		BatchID:       100,
		FirstInputSeq: 0,
		LastInputSeq:  5,
		PreStateRoot:  fill(0x01),
		PostStateRoot: fill(0x02),
		ReceiptRoot:   fill(0x04),
		OutboxRoot:    fill(0x06),
		DAHash:        fill(0x07),
		ExecutorID:    executor,
		AssetFlowSummary: codec.AssetFlowSummary{
			{Asset: asset, DepositCredit: codec.U256{31: 10}, WithdrawalDebit: codec.U256{31: 1}},
		},
		FeeTotal: codec.U256{30: 0x01, 31: 0x2c},
	}

	if err := settlementValidates(t, c); err != nil {
		t.Errorf("parity commitment: %v", err)
	}

	full := c
	for i := range full.FeeTotal {
		full.FeeTotal[i] = 0xff
	}
	if err := settlementValidates(t, full); err != nil {
		t.Errorf("full-width feeTotal: %v", err)
	}

	enc, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}

	// The codec refuses a non-zero submittedAtHeight, so the bytes are
	// patched at the field's offset.
	height := append([]byte(nil), enc...)
	copy(height[215:223], []byte{0, 0, 0, 0, 0, 0, 0x30, 0x39})
	if err := validateSubmit(t, height, c.ExecutorID); !errors.Is(err, constants.ErrForbiddenParam) {
		t.Errorf("non-zero submittedAtHeight: got %v, want ErrForbiddenParam", err)
	}

	var other types.Address
	other[0] = 0x01
	if err := validateSubmit(t, enc, other); !errors.Is(err, constants.ErrPermissionDenied) {
		t.Errorf("sender other than executorId: got %v, want ErrPermissionDenied", err)
	}

	phase1, err := hex.DecodeString(phase1CommitmentHex)
	if err != nil {
		t.Fatalf("phase1CommitmentHex: %v", err)
	}
	if err := validateSubmit(t, phase1, executor); !errors.Is(err, constants.ErrForbiddenParam) {
		t.Errorf("protocol_version 1 commitment: got %v, want ErrForbiddenParam", err)
	}
}

func TestTip(t *testing.T) {
	ord := func(i uint64) *definition.DomainInputOrdinal {
		return &definition.DomainInputOrdinal{GlobalInputIndex: i}
	}

	t.Run("nextBatchId 0 has no previous entry", func(t *testing.T) {
		f := &fakeBatches{
			cur:      definition.InputSequenceCursor{ConsumedInputCount: 4},
			ordinals: map[uint64]*definition.DomainInputOrdinal{4: ord(90)},
		}
		got, err := tip(f, anchorHeight, 1)
		if err != nil {
			t.Fatal(err)
		}
		if got.Prev != nil || got.NextBatchID != 0 || got.Height != anchorHeight || !got.HaveInput || got.FirstInput != 90 {
			t.Fatalf("tip = %+v, want a nil Prev, nextBatchId 0, the input at ordinal 4 (90) and height %d", got, anchorHeight)
		}
	})

	t.Run("returns the entry below nextBatchId", func(t *testing.T) {
		f := &fakeBatches{
			cur:     definition.InputSequenceCursor{NextBatchId: 3},
			entries: map[uint64]*definition.BatchEntry{1: batch(1, true), 2: batch(2, false)},
		}
		got, err := tip(f, anchorHeight, 1)
		if err != nil {
			t.Fatal(err)
		}
		if got.Prev != f.entries[2] || got.NextBatchID != 3 {
			t.Fatalf("tip = %+v, want entry 2 and nextBatchId 3", got)
		}
		if got.HaveInput {
			t.Fatalf("tip = %+v, want no input", got)
		}
	})

	t.Run("a missing entry is a halt", func(t *testing.T) {
		f := &fakeBatches{
			cur:     definition.InputSequenceCursor{NextBatchId: 3},
			entries: map[uint64]*definition.BatchEntry{1: batch(1, true)},
		}
		if _, err := tip(f, anchorHeight, 1); !errors.Is(err, recovery.ErrHalted) {
			t.Fatalf("err = %v, want ErrHalted", err)
		}
	})

	t.Run("read errors are returned unchanged", func(t *testing.T) {
		boom := errors.New("read failed")
		if _, err := tip(&fakeBatches{curErr: boom}, anchorHeight, 1); err != boom {
			t.Fatalf("cursor error = %v, want it returned unchanged", err)
		}
		f := &fakeBatches{cur: definition.InputSequenceCursor{NextBatchId: 1}, entryErr: boom}
		if _, err := tip(f, anchorHeight, 1); err != boom {
			t.Fatalf("entry error = %v, want it returned unchanged", err)
		}
		if _, err := tip(&fakeBatches{ordErr: boom}, anchorHeight, 1); err != boom {
			t.Fatalf("ordinal error = %v, want it returned unchanged", err)
		}
	})
}

// TestTipReadsAtTheConfirmedHeight records the height of every proof read Tip makes through a
// forwarding proxy, so a read at any other height (the frontier, for one) fails the test.
func TestTipReadsAtTheConfirmedHeight(t *testing.T) {
	fx := znndtest.Load(t)
	srv := znndtest.NewServer(t, fx, fx.ReadHeight+10)

	var mu sync.Mutex
	var heights []uint64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("proxy read: %v", err)
			return
		}
		var req struct {
			Method string
			Params []json.RawMessage
		}
		if json.Unmarshal(body, &req) == nil && req.Method == "ledger.getProof" && len(req.Params) > 0 {
			var h uint64
			if json.Unmarshal(req.Params[0], &h) == nil {
				mu.Lock()
				heights = append(heights, h)
				mu.Unlock()
			}
		}
		resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Errorf("proxy forward: %v", err)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	src := NewAnchorSource(NewReader(znnd.NewClient(proxy.URL)), 10)
	_, _ = src.Tip(fx.DomainID)

	mu.Lock()
	defer mu.Unlock()
	if len(heights) < 3 {
		t.Fatalf("getProof heights %v, want the cursor, entry and ordinal reads", heights)
	}
	for _, h := range heights {
		if h != fx.ReadHeight {
			t.Fatalf("getProof heights %v, want every read at the confirmed height %d", heights, fx.ReadHeight)
		}
	}
}

// fakeGates is a gateReader that records what it is asked for. It serves members and pillar
// activity per name, and a domain record and a Periphery record, each optional. The record it
// serves is PAUSED, which shows that gates never reads the record's status.
type fakeGates struct {
	global, domain definition.PauseState
	members        map[string]*definition.ExecutorSetMember
	active         map[string]bool
	record         *definition.DomainRecord
	periphery      *definition.PeripheryConfig
	errs           map[string]error // keyed by method name

	domainAsked  uint32
	pillarAsked  []string
	memberAsked  []string
	recordReads  int
	peripheryRds int
}

func (f *fakeGates) GlobalPauseState() (definition.PauseState, error) {
	return f.global, f.errs["global"]
}

func (f *fakeGates) DomainPauseState(domainID uint32) (definition.PauseState, error) {
	f.domainAsked = domainID
	return f.domain, f.errs["domain"]
}

func (f *fakeGates) ExecutorSetMember(pillarName string) (*definition.ExecutorSetMember, bool, error) {
	f.memberAsked = append(f.memberAsked, pillarName)
	f.pillarAsked = append(f.pillarAsked, pillarName)
	m := f.members[pillarName]
	return m, m != nil, f.errs["member"]
}

func (f *fakeGates) PillarActive(name string) (bool, error) {
	f.pillarAsked = append(f.pillarAsked, name)
	return f.active[name], f.errs["pillar"]
}

func (f *fakeGates) DomainRecord(uint32) (*definition.DomainRecord, bool, error) {
	f.recordReads++
	return f.record, f.record != nil, f.errs["record"]
}

func (f *fakeGates) PeripheryConfig() (*definition.PeripheryConfig, bool, error) {
	f.peripheryRds++
	return f.periphery, f.periphery != nil, f.errs["periphery"]
}

func activeMember(name string, addr types.Address) *definition.ExecutorSetMember {
	return &definition.ExecutorSetMember{PillarName: name, ExecutorAddress: addr, Status: definition.ExecutorStatusActive}
}

func TestGates(t *testing.T) {
	addr := types.Address{0x42}
	member := &definition.ExecutorSetMember{PillarName: "p", ExecutorAddress: addr}
	only := func(m *definition.ExecutorSetMember) map[string]*definition.ExecutorSetMember {
		if m == nil {
			return nil
		}
		return map[string]*definition.ExecutorSetMember{"p": m}
	}

	t.Run("all clear passes values through", func(t *testing.T) {
		f := &fakeGates{members: only(member), active: map[string]bool{"p": true}}
		g, err := gates(f, 77, 3, "p", addr, nil)
		if err != nil {
			t.Fatal(err)
		}
		if g.Height != 77 || g.GlobalPause || g.DomainPause || g.Member != member || !g.PillarActive {
			t.Fatalf("gates = %+v", g)
		}
		if f.domainAsked != 3 || len(f.pillarAsked) != 2 || f.pillarAsked[0] != "p" || f.pillarAsked[1] != "p" {
			t.Fatalf("asked domain %d, pillars %v; want domain 3 and pillar p twice", f.domainAsked, f.pillarAsked)
		}
	})
	t.Run("global submit pause sets the global flag only", func(t *testing.T) {
		g, err := gates(&fakeGates{global: definition.PauseState{SubmitPaused: true}}, 1, 3, "p", addr, nil)
		if err != nil || !g.GlobalPause || g.DomainPause {
			t.Fatalf("gates = %+v, %v", g, err)
		}
	})
	t.Run("domain submit pause sets the domain flag only", func(t *testing.T) {
		f := &fakeGates{domain: definition.PauseState{SubmitPaused: true}}
		g, err := gates(f, 1, 3, "p", addr, nil)
		if err != nil || g.GlobalPause || !g.DomainPause || f.domainAsked != 3 {
			t.Fatalf("gates = %+v, %v, domain asked %d", g, err, f.domainAsked)
		}
	})
	t.Run("relay pause is not a submit pause", func(t *testing.T) {
		f := &fakeGates{
			global: definition.PauseState{RelayPaused: true},
			domain: definition.PauseState{RelayPaused: true},
		}
		g, err := gates(f, 1, 3, "p", addr, nil)
		if err != nil || g.GlobalPause || g.DomainPause {
			t.Fatalf("gates = %+v, %v", g, err)
		}
	})
	t.Run("an absent member is nil", func(t *testing.T) {
		g, err := gates(&fakeGates{active: map[string]bool{"p": true}}, 1, 3, "p", addr, nil)
		if err != nil || g.Member != nil {
			t.Fatalf("gates = %+v, %v", g, err)
		}
	})
	t.Run("read errors return unchanged", func(t *testing.T) {
		for _, m := range []string{"global", "domain", "member", "pillar", "record", "periphery"} {
			boom := errors.New("boom " + m)
			f := &fakeGates{
				errs:      map[string]error{m: boom},
				record:    &definition.DomainRecord{Status: definition.DomainStatusPaused},
				periphery: &definition.PeripheryConfig{},
			}
			_, err := gates(f, 1, 3, "p", addr, nil)
			if err != boom {
				t.Fatalf("%s error = %v, want it returned unchanged", m, err)
			}
		}
	})
	t.Run("the primary rotates over the members in storage-key order", func(t *testing.T) {
		names := []string{"p", "a", "b"}
		members := map[string]*definition.ExecutorSetMember{}
		for _, n := range names {
			members[n] = activeMember(n, types.Address{0x01})
		}
		sorted := append([]string{}, names...)
		sort.Slice(sorted, func(i, j int) bool {
			return bytes.Compare(definition.ExecutorSetMemberKey(sorted[i]), definition.ExecutorSetMemberKey(sorted[j])) < 0
		})
		for e := uint64(0); e < 6; e++ {
			f := &fakeGates{members: members, active: map[string]bool{"p": true, "a": true, "b": true}}
			g, err := gates(f, e*constants.FeeEpochMomentums, 2, "p", addr, []string{"b", "a"})
			if err != nil {
				t.Fatal(err)
			}
			if want := sorted[(e+2)%3]; g.Primary != want {
				t.Fatalf("epoch %d primary = %q, want %q", e, g.Primary, want)
			}
		}
	})
	t.Run("a repeated name is read once and an unknown name is skipped", func(t *testing.T) {
		f := &fakeGates{
			members: map[string]*definition.ExecutorSetMember{"x": activeMember("x", types.Address{0x01})},
			active:  map[string]bool{"x": true},
		}
		g, err := gates(f, 1, 3, "p", addr, []string{"x", "x", "ghost"})
		if err != nil {
			t.Fatal(err)
		}
		count := map[string]int{}
		for _, n := range f.memberAsked {
			count[n]++
		}
		if count["x"] != 1 || count["ghost"] != 1 || g.Primary != "x" {
			t.Fatalf("member reads %v, primary %q; want x and ghost once each and primary x", f.memberAsked, g.Primary)
		}
	})
	t.Run("the holder is the first member with the address, of any status", func(t *testing.T) {
		other := &definition.ExecutorSetMember{PillarName: "o", ExecutorAddress: addr, Status: 1}
		f := &fakeGates{members: map[string]*definition.ExecutorSetMember{"o": other}}
		if g, err := gates(f, 1, 3, "p", addr, []string{"o"}); err != nil || g.Holder != "o" {
			t.Fatalf("holder = %q, %v; want o", g.Holder, err)
		}
		f = &fakeGates{members: only(member)}
		if g, err := gates(f, 1, 3, "p", addr, nil); err != nil || g.Holder != "p" {
			t.Fatalf("holder = %q, %v; want p", g.Holder, err)
		}
		if g, err := gates(f, 1, 3, "p", types.Address{0x99}, nil); err != nil || g.Holder != "" {
			t.Fatalf("holder = %q, %v; want none", g.Holder, err)
		}
	})
	t.Run("the primary reads the delay but no domain record", func(t *testing.T) {
		f := &fakeGates{
			members:   map[string]*definition.ExecutorSetMember{"p": activeMember("p", addr)},
			active:    map[string]bool{"p": true},
			record:    &definition.DomainRecord{BacklogSinceHeight: 1, Status: definition.DomainStatusPaused},
			periphery: &definition.PeripheryConfig{},
		}
		g, err := gates(f, 100, 3, "p", addr, nil)
		if err != nil || g.Primary != "p" || g.FallbackOpen || f.recordReads != 0 || f.peripheryRds != 1 {
			t.Fatalf("gates = %+v, %v, record reads %d, periphery reads %d", g, err, f.recordReads, f.peripheryRds)
		}
	})
	t.Run("the fallback opens after the delay", func(t *testing.T) {
		const b, delay = 50, 20
		run := func(height uint64, rec *definition.DomainRecord, cfg *definition.PeripheryConfig) bool {
			f := &fakeGates{
				members:   map[string]*definition.ExecutorSetMember{"o": activeMember("o", types.Address{0x01})},
				active:    map[string]bool{"o": true},
				record:    rec,
				periphery: cfg,
			}
			g, err := gates(f, height, 3, "p", addr, []string{"o"})
			if err != nil || g.Primary != "o" {
				t.Fatalf("gates = %+v, %v", g, err)
			}
			return g.FallbackOpen
		}
		cfg := &definition.PeripheryConfig{FallbackDelay: delay}
		rec := &definition.DomainRecord{BacklogSinceHeight: b, Status: definition.DomainStatusPaused}
		if run(b+delay-1, rec, cfg) || !run(b+delay, rec, cfg) {
			t.Fatal("fallback must be closed at B+T-1 and open at B+T")
		}
		if run(b+delay, &definition.DomainRecord{}, cfg) {
			t.Fatal("fallback open with no backlog")
		}
		if run(b+delay, nil, cfg) || run(b+delay, rec, nil) {
			t.Fatal("fallback open with a missing record")
		}
		if run(math.MaxUint64, &definition.DomainRecord{BacklogSinceHeight: 10}, &definition.PeripheryConfig{FallbackDelay: math.MaxUint64}) {
			t.Fatal("fallback open with the maximum delay")
		}
	})
	t.Run("a submit pause lapses MaxPauseDuration after it is set", func(t *testing.T) {
		const set = 10
		lapse := uint64(set + constants.MaxPauseDuration)
		pause := definition.PauseState{SubmitPaused: true, SubmitHeight: set}
		for name, mk := range map[string]func() *fakeGates{
			"global": func() *fakeGates { return &fakeGates{global: pause} },
			"domain": func() *fakeGates { return &fakeGates{domain: pause} },
		} {
			in, err := gates(mk(), lapse-1, 3, "p", addr, nil)
			if err != nil || !(in.GlobalPause || in.DomainPause) {
				t.Fatalf("%s: gates at %d = %+v, %v; want the pause in force", name, lapse-1, in, err)
			}
			out, err := gates(mk(), lapse, 3, "p", addr, nil)
			if err != nil || out.GlobalPause || out.DomainPause {
				t.Fatalf("%s: gates at %d = %+v, %v; want the pause lapsed", name, lapse, out, err)
			}
		}
	})
	t.Run("the fallback counts from the end of a submit pause", func(t *testing.T) {
		const b, delay = 50, 20
		run := func(height uint64, global, domain definition.PauseState) bool {
			f := &fakeGates{
				members:   map[string]*definition.ExecutorSetMember{"o": activeMember("o", types.Address{0x01})},
				active:    map[string]bool{"o": true},
				global:    global,
				domain:    domain,
				record:    &definition.DomainRecord{BacklogSinceHeight: b, Status: definition.DomainStatusPaused},
				periphery: &definition.PeripheryConfig{FallbackDelay: delay},
			}
			g, err := gates(f, height, 3, "p", addr, []string{"o"})
			if err != nil || g.Primary != "o" {
				t.Fatalf("gates = %+v, %v", g, err)
			}
			return g.FallbackOpen
		}
		none := definition.PauseState{}
		lifted := definition.PauseState{SubmitHeight: 100}
		if run(119, none, lifted) || !run(120, none, lifted) {
			t.Fatal("a domain submit pause lifted at 100 must close the fallback at 119 and open it at 120")
		}
		end := uint64(60 + constants.MaxPauseDuration)
		lapsed := definition.PauseState{SubmitPaused: true, SubmitHeight: 60}
		if run(end+delay-1, lapsed, none) || !run(end+delay, lapsed, none) {
			t.Fatalf("a global submit pause lapsed at %d must close the fallback at %d and open it at %d", end, end+delay-1, end+delay)
		}
		if !run(b+delay, none, definition.PauseState{SubmitHeight: 40}) {
			t.Fatal("a submit pause that ended before the backlog must leave the fallback at B+T")
		}
		if !run(b+delay, none, definition.PauseState{RelayHeight: 100}) {
			t.Fatal("a relay pause must not move the fallback")
		}
	})
}

// TestGatesEpochBoundaryAndEligibility checks the primary at the last height of an epoch and
// the first of the next, with a member marked at the epoch and with a member that is not active.
func TestGatesEpochBoundaryAndEligibility(t *testing.T) {
	addr := types.Address{0x42}
	n := constants.FeeEpochMomentums
	names := []string{"a", "b", "c"}
	sorted := append([]string{}, names...)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(definition.ExecutorSetMemberKey(sorted[i]), definition.ExecutorSetMemberKey(sorted[j])) < 0
	})
	build := func(edit func(m map[string]*definition.ExecutorSetMember)) *fakeGates {
		members := map[string]*definition.ExecutorSetMember{}
		for _, name := range names {
			members[name] = activeMember(name, types.Address{0x01})
		}
		if edit != nil {
			edit(members)
		}
		return &fakeGates{members: members, active: map[string]bool{"a": true, "b": true, "c": true}}
	}
	primary := func(f *fakeGates, height uint64) string {
		g, err := gates(f, height, 0, "a", addr, names)
		if err != nil {
			t.Fatal(err)
		}
		return g.Primary
	}

	t.Run("the primary changes exactly at the epoch start", func(t *testing.T) {
		f := build(nil)
		if got, want := primary(f, 2*n-1), sorted[1]; got != want {
			t.Fatalf("primary at the last height of epoch 1 = %q, want %q", got, want)
		}
		if got, want := primary(f, 2*n), sorted[2]; got != want {
			t.Fatalf("primary at the first height of epoch 2 = %q, want %q", got, want)
		}
	})
	t.Run("a marked member is skipped until the mark lapses", func(t *testing.T) {
		f := build(func(m map[string]*definition.ExecutorSetMember) {
			m[sorted[2]].TimedOut, m[sorted[2]].TimedOutEpoch = true, 2
		})
		if got, want := primary(f, 3*n), sorted[1]; got != want {
			t.Fatalf("primary the epoch after the mark = %q, want %q", got, want)
		}
		if got, want := primary(f, 2*n), sorted[0]; got != want {
			t.Fatalf("primary at the mark epoch = %q, want %q (index 2 of two eligible)", got, want)
		}
		if got, want := primary(f, 5*n), sorted[2]; got != want {
			t.Fatalf("primary after the mark lapses = %q, want %q", got, want)
		}
	})
	t.Run("every member marked leaves all of them eligible", func(t *testing.T) {
		f := build(func(m map[string]*definition.ExecutorSetMember) {
			for _, x := range m {
				x.TimedOut, x.TimedOutEpoch = true, 1
			}
		})
		if got, want := primary(f, 2*n), sorted[2]; got != want {
			t.Fatalf("primary = %q, want %q", got, want)
		}
	})
	t.Run("a member whose pillar is revoked is skipped", func(t *testing.T) {
		f := build(nil)
		f.active[sorted[2]] = false
		if got, want := primary(f, 2*n), sorted[0]; got != want {
			t.Fatalf("primary = %q, want %q", got, want)
		}
	})
	t.Run("no active member leaves no primary and opens the fallback", func(t *testing.T) {
		f := build(nil)
		f.active = map[string]bool{}
		f.record = &definition.DomainRecord{BacklogSinceHeight: 1}
		f.periphery = &definition.PeripheryConfig{FallbackDelay: 1}
		g, err := gates(f, 2*n, 0, "a", addr, names)
		if err != nil || g.Primary != "" || !g.FallbackOpen {
			t.Fatalf("gates = %+v, %v; want no primary and the fallback open", g, err)
		}
	})
	t.Run("the fallback stays closed below the backlog height", func(t *testing.T) {
		f := build(nil)
		f.active["a"] = false
		f.record = &definition.DomainRecord{BacklogSinceHeight: 500}
		f.periphery = &definition.PeripheryConfig{FallbackDelay: 0}
		g, err := gates(f, 400, 0, "a", addr, names)
		if err != nil || g.FallbackOpen {
			t.Fatalf("gates = %+v, %v; want the fallback closed", g, err)
		}
	})
}

// TestGatesReadAtTheConfirmedHeight records the height of every proof read Gates makes. The
// fixture holds no Pillar contract proof, so the pillar read, which is last, fails after its
// height is recorded.
func TestGatesReadAtTheConfirmedHeight(t *testing.T) {
	fx := znndtest.Load(t)
	srv := znndtest.NewServer(t, fx, fx.ReadHeight+10)

	var mu sync.Mutex
	var heights []uint64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("proxy read: %v", err)
			return
		}
		var req struct {
			Method string
			Params []json.RawMessage
		}
		if json.Unmarshal(body, &req) == nil && req.Method == "ledger.getProof" && len(req.Params) > 0 {
			var h uint64
			if json.Unmarshal(req.Params[0], &h) == nil {
				mu.Lock()
				heights = append(heights, h)
				mu.Unlock()
			}
		}
		resp, err := http.Post(srv.URL, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Errorf("proxy forward: %v", err)
			return
		}
		defer resp.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	src := NewAnchorSource(NewReader(znnd.NewClient(proxy.URL)), 10)
	_, _ = src.Gates(fx.DomainID, fx.PillarName, fx.ExecutorAddress)

	mu.Lock()
	defer mu.Unlock()
	if len(heights) < 4 {
		t.Fatalf("getProof heights %v, want the two pauses, the member and the pillar reads", heights)
	}
	for _, h := range heights {
		if h != fx.ReadHeight {
			t.Fatalf("getProof heights %v, want every read at the confirmed height %d", heights, fx.ReadHeight)
		}
	}
}

// TestGatesKeepAMemberTheNodeStopsListing checks that a member an
// earlier read proved present stays in the member list when the node
// stops listing it.
func TestGatesKeepAMemberTheNodeStopsListing(t *testing.T) {
	addr := types.Address{0x42}
	n := constants.FeeEpochMomentums
	build := func() *fakeGates {
		return &fakeGates{
			members: map[string]*definition.ExecutorSetMember{
				"p": activeMember("p", addr),
				"a": activeMember("a", types.Address{0x01}),
				"b": activeMember("b", types.Address{0x02}),
			},
			active: map[string]bool{"p": true, "a": true, "b": true},
		}
	}

	t.Run("the primary", func(t *testing.T) {
		height := uint64(0)
		for e := uint64(1); e < 12; e++ {
			full, err := gates(build(), e*n, 0, "p", addr, []string{"a", "b"})
			if err != nil {
				t.Fatal(err)
			}
			short, err := gates(build(), e*n, 0, "p", addr, []string{"a"})
			if err != nil {
				t.Fatal(err)
			}
			if full.Primary != short.Primary {
				height = e * n
				break
			}
		}
		if height == 0 {
			t.Fatal("no epoch gives the lists {a, b} and {a} different primaries")
		}
		want, err := gates(build(), height, 0, "p", addr, []string{"a", "b"})
		if err != nil {
			t.Fatal(err)
		}
		a := NewAnchorSource(nil, 10)
		f := build()
		first, err := a.gatesAt(f, height, 0, "p", addr, []string{"a", "b"})
		if err != nil {
			t.Fatal(err)
		}
		second, err := a.gatesAt(f, height, 0, "p", addr, []string{"a"})
		if err != nil {
			t.Fatal(err)
		}
		if first.Primary != want.Primary || second.Primary != want.Primary {
			t.Fatalf("primaries %q and %q, want %q from the full set", first.Primary, second.Primary, want.Primary)
		}
	})
	t.Run("the holder", func(t *testing.T) {
		f := build()
		f.members["o"] = &definition.ExecutorSetMember{PillarName: "o", ExecutorAddress: addr, Status: definition.ExecutorStatusActive}
		delete(f.members, "p")
		a := NewAnchorSource(nil, 10)
		for _, listed := range [][]string{{"o"}, nil} {
			g, err := a.gatesAt(f, 5, 0, "p", addr, listed)
			if err != nil {
				t.Fatal(err)
			}
			if g.Holder != "o" {
				t.Fatalf("holder with listed %v = %q, want o", listed, g.Holder)
			}
		}
	})
	t.Run("a name proved absent is not kept", func(t *testing.T) {
		a := NewAnchorSource(nil, 10)
		if _, err := a.gatesAt(build(), 5, 0, "p", addr, []string{"ghost"}); err != nil {
			t.Fatal(err)
		}
		got := map[string]bool{}
		for _, name := range a.members.list() {
			got[name] = true
		}
		if !got["p"] || got["ghost"] {
			t.Fatalf("known members %v, want p and not ghost", a.members.list())
		}
	})
	t.Run("through Gates", func(t *testing.T) {
		fx := znndtest.Load(t)
		srv := znndtest.NewServer(t, fx, fx.ReadHeight+10)
		src := NewAnchorSource(NewReader(znnd.NewClient(srv.URL)), 10)
		_, _ = src.Gates(fx.DomainID, fx.PillarName, fx.ExecutorAddress)
		found := false
		for _, name := range src.members.list() {
			found = found || name == fx.PillarName
		}
		if !found {
			t.Fatalf("known members %v, want %q", src.members.list(), fx.PillarName)
		}
	})
}

// fakeRelay is a relayReader. Its cursor and entry reads come from the
// embedded fakeBatches; flags lists the processed ids.
type fakeRelay struct {
	fakeBatches
	global, domain definition.PauseState
	meta           definition.ReleaseQueueMeta
	flags          map[types.Hash]bool
	errs           map[string]error // keyed by method name
	cursorReads    int
	metaReads      int
	flagReads      int
}

func (f *fakeRelay) InputSequenceCursor(d uint32) (*definition.InputSequenceCursor, error) {
	f.cursorReads++
	return f.fakeBatches.InputSequenceCursor(d)
}

func (f *fakeRelay) GlobalPauseState() (definition.PauseState, error) {
	return f.global, f.errs["global"]
}

func (f *fakeRelay) DomainPauseState(uint32) (definition.PauseState, error) {
	return f.domain, f.errs["domain"]
}

func (f *fakeRelay) ReleaseQueueMeta(d uint32) (*definition.ReleaseQueueMeta, error) {
	f.metaReads++
	m := f.meta
	m.DomainId = d
	return &m, f.errs["meta"]
}

func (f *fakeRelay) OutboxProcessed(id types.Hash) (bool, error) {
	f.flagReads++
	return f.flags[id], f.errs["flag"]
}

func TestRelay(t *testing.T) {
	ids := []types.Hash{{0x01}, {0x02}, {0x03}}

	t.Run("pauses and queue length", func(t *testing.T) {
		rs, err := relay(&fakeRelay{meta: definition.ReleaseQueueMeta{Head: 2, Tail: 7}}, anchorHeight, 3, nil)
		if err != nil || rs.Height != anchorHeight || rs.Paused || rs.QueueLen != 5 {
			t.Fatalf("relay = %+v, %v; want height %d, not paused, queue 5", rs, err, anchorHeight)
		}
		for _, f := range []*fakeRelay{
			{global: definition.PauseState{RelayPaused: true}},
			{domain: definition.PauseState{RelayPaused: true}},
		} {
			if rs, err := relay(f, anchorHeight, 3, nil); err != nil || !rs.Paused {
				t.Fatalf("relay = %+v, %v; want paused", rs, err)
			}
		}
		for _, f := range []*fakeRelay{
			{global: definition.PauseState{SubmitPaused: true}},
			{domain: definition.PauseState{SubmitPaused: true}},
		} {
			if rs, err := relay(f, anchorHeight, 3, nil); err != nil || rs.Paused {
				t.Fatalf("relay = %+v, %v; want a submit pause to leave relay unpaused", rs, err)
			}
		}
	})

	t.Run("a relay pause lapses MaxPauseDuration after it is set", func(t *testing.T) {
		const set = 10
		lapse := uint64(set + constants.MaxPauseDuration)
		pause := definition.PauseState{RelayPaused: true, RelayHeight: set}
		for name, mk := range map[string]func() *fakeRelay{
			"global": func() *fakeRelay { return &fakeRelay{global: pause} },
			"domain": func() *fakeRelay { return &fakeRelay{domain: pause} },
		} {
			if rs, err := relay(mk(), lapse-1, 3, nil); err != nil || !rs.Paused {
				t.Fatalf("%s: relay at %d = %+v, %v; want paused", name, lapse-1, rs, err)
			}
			if rs, err := relay(mk(), lapse, 3, nil); err != nil || rs.Paused {
				t.Fatalf("%s: relay at %d = %+v, %v; want the pause lapsed", name, lapse, rs, err)
			}
		}
	})

	t.Run("the relay pause end height", func(t *testing.T) {
		const set, lift = 10, 30
		end := uint64(set + constants.MaxPauseDuration)
		pausedAt := func(h uint64) definition.PauseState {
			return definition.PauseState{RelayPaused: true, RelayHeight: h}
		}
		for name, tc := range map[string]struct {
			f    *fakeRelay
			want uint64
		}{
			"no pause":       {&fakeRelay{}, 0},
			"global set":     {&fakeRelay{global: pausedAt(set)}, end},
			"domain set":     {&fakeRelay{domain: pausedAt(set)}, end},
			"global lifted":  {&fakeRelay{global: definition.PauseState{RelayHeight: lift}}, lift},
			"domain lifted":  {&fakeRelay{domain: definition.PauseState{RelayHeight: lift}}, lift},
			"the later one":  {&fakeRelay{global: pausedAt(set), domain: definition.PauseState{RelayHeight: lift}}, end},
			"the later lift": {&fakeRelay{global: definition.PauseState{RelayHeight: 5}, domain: definition.PauseState{RelayHeight: lift}}, lift},
			"a submit pause": {&fakeRelay{global: definition.PauseState{SubmitPaused: true, SubmitHeight: set}}, 0},
		} {
			rs, err := relay(tc.f, anchorHeight, 3, nil)
			if err != nil || rs.PauseEnd != tc.want {
				t.Fatalf("%s: PauseEnd = %d, %v; want %d", name, rs.PauseEnd, err, tc.want)
			}
		}
	})

	t.Run("a queue head above its tail halts", func(t *testing.T) {
		_, err := relay(&fakeRelay{meta: definition.ReleaseQueueMeta{Head: 4, Tail: 3}}, anchorHeight, 3, nil)
		mustHalt(t, "relay", err)
	})

	t.Run("a nil query reads no cursor, entry or flag", func(t *testing.T) {
		f := &fakeRelay{fakeBatches: fakeBatches{cur: definition.InputSequenceCursor{NextBatchId: 5}}, flags: map[types.Hash]bool{ids[0]: true}}
		rs, err := relay(f, anchorHeight, 3, nil)
		if err != nil || rs.Entry != nil || rs.Processed != 0 {
			t.Fatalf("relay = %+v, %v", rs, err)
		}
		if f.cursorReads != 0 || f.entryReads != 0 || f.flagReads != 0 {
			t.Fatalf("reads: cursor %d, entry %d, flag %d; want none", f.cursorReads, f.entryReads, f.flagReads)
		}
	})

	t.Run("the entry and the flags", func(t *testing.T) {
		e := batch(2, true)
		f := &fakeRelay{
			fakeBatches: fakeBatches{cur: definition.InputSequenceCursor{NextBatchId: 3}, entries: map[uint64]*definition.BatchEntry{2: e}},
			flags:       map[types.Hash]bool{ids[0]: true, ids[1]: true, ids[2]: false},
		}
		rs, err := relay(f, anchorHeight, 3, &RelayQuery{BatchID: 2, IDs: ids})
		if err != nil || rs.Entry != e || rs.Processed != 2 {
			t.Fatalf("relay = %+v, %v; want the entry and 2 processed", rs, err)
		}
		if f.flagReads != 3 {
			t.Fatalf("%d flag reads, want 3 (stopping at the first false)", f.flagReads)
		}
	})

	t.Run("flags stop at the first that is not set", func(t *testing.T) {
		f := &fakeRelay{flags: map[types.Hash]bool{ids[1]: true, ids[2]: true}}
		rs, err := relay(f, anchorHeight, 3, &RelayQuery{BatchID: 0, IDs: ids})
		if err != nil || rs.Processed != 0 || f.flagReads != 1 {
			t.Fatalf("relay = %+v, %v with %d flag reads; want 0 processed after 1 read", rs, err, f.flagReads)
		}
	})

	t.Run("a batch not below nextBatchId has no entry but still reads the flags", func(t *testing.T) {
		f := &fakeRelay{
			fakeBatches: fakeBatches{cur: definition.InputSequenceCursor{NextBatchId: 2}},
			flags:       map[types.Hash]bool{ids[0]: true},
		}
		rs, err := relay(f, anchorHeight, 3, &RelayQuery{BatchID: 2, IDs: ids[:1]})
		if err != nil || rs.Entry != nil || rs.Processed != 1 || f.entryReads != 0 {
			t.Fatalf("relay = %+v, %v with %d entry reads; want no entry and 1 processed", rs, err, f.entryReads)
		}
	})

	t.Run("a missing entry below nextBatchId halts", func(t *testing.T) {
		f := &fakeRelay{fakeBatches: fakeBatches{cur: definition.InputSequenceCursor{NextBatchId: 3}}}
		_, err := relay(f, anchorHeight, 3, &RelayQuery{BatchID: 1, IDs: ids})
		mustHalt(t, "relay", err)
	})

	t.Run("read errors return unchanged", func(t *testing.T) {
		for _, m := range []string{"global", "domain", "meta", "flag"} {
			boom := errors.New("boom " + m)
			f := &fakeRelay{errs: map[string]error{m: boom}}
			if _, err := relay(f, anchorHeight, 3, &RelayQuery{IDs: ids}); err != boom {
				t.Fatalf("%s error = %v, want it returned unchanged", m, err)
			}
		}
		boom := errors.New("boom cursor")
		if _, err := relay(&fakeRelay{fakeBatches: fakeBatches{curErr: boom}}, anchorHeight, 3, &RelayQuery{IDs: ids}); err != boom {
			t.Fatalf("cursor error = %v, want it returned unchanged", err)
		}
		boom = errors.New("boom entry")
		f := &fakeRelay{fakeBatches: fakeBatches{cur: definition.InputSequenceCursor{NextBatchId: 3}, entryErr: boom}}
		if _, err := relay(f, anchorHeight, 3, &RelayQuery{BatchID: 1, IDs: ids}); err != boom {
			t.Fatalf("entry error = %v, want it returned unchanged", err)
		}
	})
}
