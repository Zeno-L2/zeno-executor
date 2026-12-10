package batch

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
)

// withFee sets the fee of the queued input at index idx.
func (f *alignedFixture) withFee(idx uint64, fee codec.U256) {
	f.t.Helper()
	for i := range f.src.inputs {
		if f.src.inputs[i].Ctx.GlobalInputIndex == idx {
			f.src.inputs[i].Fee = fee
			return
		}
	}
	f.t.Fatalf("no queued input %d", idx)
}

// stored returns the bundle and the newest receipt sidecar the
// fixture's stores hold for b.
func (f *alignedFixture) stored(b Batch) (bundle, sidecar []byte) {
	f.t.Helper()
	bundle, err := f.cfg.Bundles.Get(b.Commitment.DAHash)
	if err != nil {
		f.t.Fatalf("bundle: %v", err)
	}
	puts := f.cfg.Receipts.(*fakeReceiptStore).puts
	return bundle, puts[len(puts)-1].sidecar
}

// feeBatchOverFour builds one batch over inputs 0..3 where input 1 paid
// a fee.
func feeBatchOverFour(t *testing.T) (*alignedFixture, Batch) {
	t.Helper()
	f := newAligned(t, seq(0, 3)...)
	f.withFee(1, u256N(5))
	b, ok, err := f.d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	return f, b
}

func TestRecordsRebuildABatch(t *testing.T) {
	f, b := feeBatchOverFour(t)
	c := b.Commitment
	if c.FeeTotal != u256N(5) || len(b.Fees) != 1 || b.Fees[1] != u256N(5) {
		t.Fatalf("batch fees = %v, feeTotal %x, want input 1 at 5", b.Fees, c.FeeTotal)
	}
	bundle, sidecar := f.stored(b)

	recs, err := Records(c, bundle, sidecar, b.Fees)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	for i, r := range recs {
		if r.Index() != uint64(i) {
			t.Fatalf("record %d has index %d", i, r.Index())
		}
	}

	d, err := New(f.cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	same, err := d.Assemble(c.BatchID, recs)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if !reflect.DeepEqual(same.Commitment, c) || !bytes.Equal(same.Bundle, b.Bundle) || !reflect.DeepEqual(same.Fees, b.Fees) {
		t.Fatalf("rebuilt batch differs from the built one:\n got %+v\nwant %+v", same.Commitment, c)
	}

	moved, err := d.Assemble(c.BatchID+5, recs)
	if err != nil {
		t.Fatalf("Assemble at another id: %v", err)
	}
	if moved.Commitment.BatchID != c.BatchID+5 || moved.Commitment.DAHash != c.DAHash || moved.Commitment.ReceiptRoot == c.ReceiptRoot {
		t.Fatalf("batch at another id = %+v, want the same daHash and another receiptRoot", moved.Commitment)
	}
	for _, r := range moved.Receipts {
		if r.BatchID != c.BatchID+5 {
			t.Fatalf("receipt names batch %d, want %d", r.BatchID, c.BatchID+5)
		}
	}
	_, movedSidecar := f.stored(moved)
	if _, err := Records(c, bundle, movedSidecar, b.Fees); err != nil {
		t.Fatalf("Records over a sidecar written for another batch id: %v", err)
	}
	if next := d.batchID; next != c.BatchID+6 {
		t.Fatalf("driver's next batch id = %d, want %d", next, c.BatchID+6)
	}
}

func TestRecordsRejects(t *testing.T) {
	f, b := feeBatchOverFour(t)
	c := b.Commitment
	bundle, sidecar := f.stored(b)
	receipts, _, err := codec.DecodeReceiptSidecar(sidecar)
	if err != nil {
		t.Fatalf("decode sidecar: %v", err)
	}
	encode := func(rs []codec.Receipt) []byte {
		t.Helper()
		out, err := codec.EncodeReceiptSidecar(rs)
		if err != nil {
			t.Fatalf("encode sidecar: %v", err)
		}
		return out
	}

	cases := []struct {
		name    string
		sidecar []byte
		fees    map[uint64]codec.U256
		want    string
	}{
		{"a receipt's status changed", func() []byte {
			rs := append([]codec.Receipt(nil), receipts...)
			rs[2].Status = codec.StatusRevert
			return encode(rs)
		}(), b.Fees, "receiptRoot"},
		{"no fees for a batch with a fee total", sidecar, nil, "feeTotal"},
		{"a fee outside the batch", sidecar, map[uint64]codec.U256{1: u256N(5), 99: {}}, "not in the batch"},
		{"one receipt fewer", encode(receipts[:len(receipts)-1]), b.Fees, "receipts"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Records(c, bundle, tc.sidecar, tc.fees)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "batch 100") {
				t.Fatalf("Records error = %v, want one naming batch 100 and %q", err, tc.want)
			}
		})
	}
}

func TestResumeContinuesAnOpenBatch(t *testing.T) {
	ref := newAligned(t, seq(0, 3)...)
	ref.withFee(1, u256N(5))
	want, ok, err := ref.d.NextBatchTo(3)
	if err != nil || !ok {
		t.Fatalf("reference NextBatchTo: ok=%v err=%v", ok, err)
	}

	// first builds the batch the resumed driver continues, over the
	// inputs first, and returns its records.
	first := func(t *testing.T, budget func(c [4]uint64) uint64, first ...uint64) (*alignedFixture, []Record) {
		t.Helper()
		f := newAligned(t, first...)
		f.withFee(1, u256N(5))
		if budget != nil {
			f.d.maxCheckBytes = budget(checkSizes(t, want, codec.Phase1RuntimeConfig()))
		}
		b, ok, err := f.d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		bundle, sidecar := f.stored(b)
		recs, err := Records(b.Commitment, bundle, sidecar, b.Fees)
		if err != nil {
			t.Fatalf("Records: %v", err)
		}
		return f, recs
	}
	finish := func(t *testing.T, f *alignedFixture, recs []Record, rest ...uint64) {
		t.Helper()
		if err := f.d.Resume(want.Commitment.BatchID, recs); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		f.queue(rest...)
		f.withFee(1, u256N(5))
		got, ok, err := f.d.NextBatchTo(3)
		if err != nil || !ok {
			t.Fatalf("NextBatchTo: ok=%v err=%v", ok, err)
		}
		if !reflect.DeepEqual(got.Commitment, want.Commitment) || !bytes.Equal(got.Bundle, want.Bundle) {
			t.Fatalf("resumed batch = %+v, want %+v", got.Commitment, want.Commitment)
		}
	}

	t.Run("continues from the source", func(t *testing.T) {
		f, recs := first(t, nil, 0, 1)
		finish(t, f, recs, 2, 3)
	})
	t.Run("continues with a carried record", func(t *testing.T) {
		f, recs := first(t, func(c [4]uint64) uint64 { return c[0] + c[1] }, 0, 1, 2)
		if len(recs) != 2 || f.d.carried == nil {
			t.Fatalf("setup: %d records, carried %v, want 2 records and a carried input", len(recs), f.d.carried)
		}
		finish(t, f, recs, 3)
	})
	t.Run("refuses a driver that holds open records", func(t *testing.T) {
		f := newAligned(t, 0, 1)
		if _, ok, err := f.d.NextBatchTo(5); ok || err != nil {
			t.Fatalf("NextBatchTo on a drained source: ok=%v err=%v", ok, err)
		}
		open, id := len(f.d.open), f.d.batchID
		if open != 2 {
			t.Fatalf("setup: driver holds %d open records, want 2", open)
		}
		err := f.d.Resume(id+3, []Record{{}})
		if err == nil || !strings.Contains(err.Error(), "inputs 0-1") {
			t.Fatalf("Resume error = %v, want one naming inputs 0-1", err)
		}
		if len(f.d.open) != open || f.d.batchID != id {
			t.Fatalf("Resume changed the driver: %d open records, next id %d", len(f.d.open), f.d.batchID)
		}
	})
}

// checkSizes returns the check bytes of the first four records of b.
func checkSizes(t *testing.T, b Batch, rc codec.RuntimeConfig) [4]uint64 {
	t.Helper()
	recs, err := codec.DecodeBundle(b.Bundle, rc)
	if err != nil || len(recs) < 4 {
		t.Fatalf("DecodeBundle: %v, %d records", err, len(recs))
	}
	var out [4]uint64
	for i := range out {
		recs[i].ExecutionResult = nil
		out[i] = checkBytes(recs[i], rc)
	}
	return out
}

// TestRecordsRebuildAMixedBatch rebuilds a batch that holds a contract
// withdrawal, a faulted input with a refund, a deposit and a fee, and
// requires the rebuilt commitment to equal the built one in every
// field, including the asset flow, the outbox root and the fee total.
func TestRecordsRebuildAMixedBatch(t *testing.T) {
	assetA, assetB := assetN(1), assetN(2)
	contractID := hashN(2)
	inputs := []ledger.Input{
		ledgerInput(0, callPayload(t, hashN(1), contractID, assetA, u256N(30))),
		ledgerInput(1, callPayload(t, hashN(1), hashN(3), assetB, u256N(7))),
		ledgerInput(2, callPayload(t, hashN(1), contractID, codec.AssetID{}, codec.U256{})),
	}
	inputs[1].Fee = u256N(4)
	dom := &fakeDomain{steps: []fakeStep{
		{effects: claiming(withdrawalEffects(contractID, 0, assetA, u256N(11)), u256N(30))},
		{effects: refundEffects(1, assetB, u256N(7))},
		{effects: domain.Effects{
			Status:     codec.StatusSuccess,
			ContractID: contractID,
			StateDiff:  []domain.StateDiffEntry{{Path: pathN(3), Value: []byte{2}}},
		}},
	}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	b, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	c := b.Commitment
	var debit, credit bool
	for _, e := range c.AssetFlowSummary {
		debit = debit || e.WithdrawalDebit != (codec.U256{})
		credit = credit || e.DepositCredit != (codec.U256{})
	}
	if !debit || !credit || c.FeeTotal != u256N(4) || c.OutboxRoot == (types.Hash{}) {
		t.Fatalf("setup: commitment %+v lacks a debit, a credit, a fee or an outbox", c)
	}

	bundle, err := cfg.Bundles.Get(c.DAHash)
	if err != nil {
		t.Fatalf("bundle: %v", err)
	}
	puts := cfg.Receipts.(*fakeReceiptStore).puts
	sidecar := puts[len(puts)-1].sidecar
	recs, err := Records(c, bundle, sidecar, b.Fees)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}

	again, err := New(testConfig(t, &fakeDomain{}, &fakeInputSource{}, newFakeBundleStore()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, err := again.Assemble(c.BatchID, recs)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	if !reflect.DeepEqual(got.Commitment, c) {
		t.Fatalf("rebuilt commitment differs:\n got %+v\nwant %+v", got.Commitment, c)
	}
	if !bytes.Equal(got.Bundle, b.Bundle) || !reflect.DeepEqual(got.Fees, b.Fees) {
		t.Fatal("rebuilt bundle or fees differ from the built batch's")
	}
}
