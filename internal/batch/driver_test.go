package batch

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// --- fakes ---

// fakeStep is one input's scripted DecodeInput/Apply outcome: an error from either call, the
// paths Apply should Len and then read against the accessor (to produce witnesses), and the
// Effects Apply returns.
type fakeStep struct {
	decodeErr error
	lens      []trie.Path
	reads     []trie.Path
	applyErr  error
	effects   domain.Effects
}

// fakeDomain is a scripted domain.Domain: DecodeInput/Apply pairs advance through steps in
// order, one pair per input, in the style of internal/ledger/follower_test.go's fakes.
type fakeDomain struct {
	steps []fakeStep
	idx   int
	accs  []domain.StateAccess
	// log, when set, receives "apply i" for the step each Apply runs.
	log *[]string
}

func (d *fakeDomain) Genesis() domain.StateInit { return domain.StateInit{} }

func (d *fakeDomain) DecodeInput(ctx domain.InputContext, payload []byte) (domain.Input, error) {
	s := d.steps[d.idx]
	if s.decodeErr != nil {
		return nil, s.decodeErr
	}
	return payload, nil
}

func (d *fakeDomain) Apply(acc domain.StateAccess, in domain.Input) (domain.Effects, error) {
	d.accs = append(d.accs, acc)
	s := d.steps[d.idx]
	if d.log != nil {
		*d.log = append(*d.log, fmt.Sprintf("apply %d", d.idx))
	}
	d.idx++
	for _, p := range s.lens {
		if _, _, err := acc.Len(p); err != nil {
			panic(err)
		}
	}
	for _, p := range s.reads {
		if _, _, err := acc.Read(p); err != nil {
			panic(err)
		}
	}
	if s.applyErr != nil {
		return domain.Effects{}, s.applyErr
	}
	return s.effects, nil
}

// fakeInputSource serves a fixed input list, then errTail once nothing remains — repeatedly if
// permanent, else cleared after the first read, exactly as the real MomentumSource classes the
// Driver's error contract distinguishes.
type fakeInputSource struct {
	inputs    []ledger.Input
	pos       int
	errTail   error
	permanent bool
}

func (s *fakeInputSource) Next() (ledger.Input, bool, error) {
	if s.pos < len(s.inputs) {
		in := s.inputs[s.pos]
		s.pos++
		return in, true, nil
	}
	if s.errTail != nil {
		err := s.errTail
		if !s.permanent {
			s.errTail = nil
		}
		return ledger.Input{}, false, err
	}
	return ledger.Input{}, false, nil
}

// fakeBundleStore is an in-memory BundleStore; flipByte, when true, makes Get return the stored
// bundle with its first byte flipped, to exercise the DAHash round-trip check.
type fakeBundleStore struct {
	m        map[types.Hash][]byte
	flipByte bool
	// putErr and getErr, when set, are returned by Put and Get.
	putErr, getErr error
}

func newFakeBundleStore() *fakeBundleStore { return &fakeBundleStore{m: map[types.Hash][]byte{}} }

func (s *fakeBundleStore) Put(daHash types.Hash, bundle []byte) error {
	if s.putErr != nil {
		return s.putErr
	}
	s.m[daHash] = append([]byte(nil), bundle...)
	return nil
}

func (s *fakeBundleStore) Get(daHash types.Hash) ([]byte, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	b, ok := s.m[daHash]
	if !ok {
		return nil, fmt.Errorf("fakeBundleStore: no bundle for %x", daHash)
	}
	out := append([]byte(nil), b...)
	if s.flipByte && len(out) > 0 {
		out[0] ^= 0xFF
	}
	return out, nil
}

// fakeReceiptStore is an in-memory ReceiptStore that records every Put; when err is set, Put
// returns it and records nothing.
type fakeReceiptStore struct {
	puts []receiptPut
	err  error
}

type receiptPut struct {
	daHash, receiptRoot types.Hash
	sidecar             []byte
}

func newFakeReceiptStore() *fakeReceiptStore { return &fakeReceiptStore{} }

func (s *fakeReceiptStore) Put(daHash, receiptRoot types.Hash, sidecar []byte) error {
	if s.err != nil {
		return s.err
	}
	s.puts = append(s.puts, receiptPut{daHash, receiptRoot, append([]byte(nil), sidecar...)})
	return nil
}

// --- helpers ---

func openTestStore(t *testing.T) *state.Store {
	t.Helper()
	s := state.OpenEmpty()
	t.Cleanup(func() { s.Close() })
	return s
}

func testConfig(t *testing.T, dom domain.Domain, inputs InputSource, bundles BundleStore) Config {
	t.Helper()
	return Config{
		DomainID:     7,
		ExecutorID:   types.Address{9},
		Domain:       dom,
		Store:        openTestStore(t),
		Inputs:       inputs,
		Bundles:      bundles,
		Receipts:     newFakeReceiptStore(),
		FirstBatchID: 100,
	}
}

func hashN(b byte) types.Hash {
	var h types.Hash
	h[0] = b
	return h
}

func pathN(b byte) trie.Path {
	var p trie.Path
	p[0] = b
	return p
}

func assetN(b byte) codec.AssetID {
	var a codec.AssetID
	a[31] = b
	return a
}

func u256Big(v *big.Int) codec.U256 {
	var out codec.U256
	b := v.Bytes()
	copy(out[32-len(b):], b)
	return out
}

func u256N(v uint64) codec.U256 { return u256Big(big.NewInt(int64(v))) }

// callPayload builds a canonical kind-0 (CallL2) input payload.
func callPayload(t *testing.T, src, target types.Hash, asset codec.AssetID, amount codec.U256) []byte {
	t.Helper()
	in := codec.Input{
		SourceAccountBlockHash: src,
		Args:                   codec.CallL2Args{TargetContract: target, PlasmaLimit: 0, DepositAsset: asset, DepositAmount: amount},
	}
	b, err := in.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode input: %v", err)
	}
	return b
}

// unsupportedPayload is a raw input_kind || source_account_block_hash prefix for a kind
// outside the defined kinds 0..8, with no defined tail.
func unsupportedPayload(kind byte, src types.Hash) []byte {
	b := make([]byte, 33)
	b[0] = kind
	copy(b[1:], src[:])
	return b
}

// capFunc is a domain.CapLookup backed by a function.
type capFunc func(codec.AssetID) (codec.U256, error)

func (f capFunc) MaxBatchWithdrawals(assets []codec.AssetID) ([]codec.U256, error) {
	out := make([]codec.U256, len(assets))
	for i, a := range assets {
		v, err := f(a)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// allCaps answers v for every asset.
func allCaps(v codec.U256) capFunc {
	return func(codec.AssetID) (codec.U256, error) { return v, nil }
}

// ledgerInput's cap is 2^255 for every asset, the cap the driver tests were written against.
func ledgerInput(idx uint64, payload []byte) ledger.Input {
	return ledger.Input{Ctx: domain.InputContext{RuntimeConfig: codec.Phase1RuntimeConfig(), GlobalInputIndex: idx, L1Sender: types.Address{1}, Caps: allCaps(codec.U256{0x80})}, Payload: payload}
}

// withdrawalEffects is a SUCCESS Effects carrying one contract-emitted L1Withdrawal.
func withdrawalEffects(contractID types.Hash, idx uint64, asset codec.AssetID, amount codec.U256) domain.Effects {
	return domain.Effects{
		Status:     codec.StatusSuccess,
		ContractID: contractID,
		OutboxMessages: []codec.OutboxMessage{
			{SourceContract: contractID, InputIndex: idx, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: amount}},
		},
	}
}

// manyWithdrawalsEffects is a SUCCESS Effects carrying one contract-emitted L1Withdrawal per
// asset in assets, each of amount.
func manyWithdrawalsEffects(contractID types.Hash, idx uint64, assets []codec.AssetID, amount codec.U256) domain.Effects {
	msgs := make([]codec.OutboxMessage, len(assets))
	for i, a := range assets {
		msgs[i] = codec.OutboxMessage{SourceContract: contractID, InputIndex: idx, OutboxIndex: uint32(i), Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: a, Amount: amount}}
	}
	return domain.Effects{Status: codec.StatusSuccess, ContractID: contractID, OutboxMessages: msgs}
}

// claiming returns eff with its ClaimedDeposit set to claimed, so the
// input owes no refund when claimed is its whole deposit.
func claiming(eff domain.Effects, claimed codec.U256) domain.Effects {
	eff.ClaimedDeposit = claimed
	return eff
}

// refundEffects is the failure shape: no contract content, one runtime-emitted refund (edge
// case 7).
func refundEffects(idx uint64, asset codec.AssetID, amount codec.U256) domain.Effects {
	return domain.Effects{
		Status: codec.StatusRuntimeFault,
		OutboxMessages: []codec.OutboxMessage{
			{SourceContract: types.Hash{}, InputIndex: idx, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: amount}},
		},
	}
}

// --- test 1: replay determinism ---

func TestDriverReplayDeterminism(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)

	buildInputsAndDomain := func() (*fakeDomain, []ledger.Input) {
		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
			ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{effects: withdrawalEffects(contractID, 0, assetN(1), u256N(10))},
			{effects: withdrawalEffects(contractID, 1, assetN(1), u256N(20))},
		}}
		return dom, inputs
	}

	run := func() Batch {
		dom, inputs := buildInputsAndDomain()
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		return got
	}

	a := run()
	b := run()

	if a.Commitment.PreStateRoot != b.Commitment.PreStateRoot || a.Commitment.PostStateRoot != b.Commitment.PostStateRoot {
		t.Fatalf("roots differ:\n a = %+v\n b = %+v", a.Commitment, b.Commitment)
	}
	if !bytes.Equal(a.Bundle, b.Bundle) {
		t.Fatalf("Bundle differs:\n a = %x\n b = %x", a.Bundle, b.Bundle)
	}
	if a.Commitment.DAHash != b.Commitment.DAHash {
		t.Fatalf("DAHash differs: %x vs %x", a.Commitment.DAHash, b.Commitment.DAHash)
	}
	if len(a.Receipts) != len(b.Receipts) {
		t.Fatalf("receipt count differs: %d vs %d", len(a.Receipts), len(b.Receipts))
	}
	for i := range a.Receipts {
		ea, err := a.Receipts[i].Encode()
		if err != nil {
			t.Fatalf("encode receipt %d (a): %v", i, err)
		}
		eb, err := b.Receipts[i].Encode()
		if err != nil {
			t.Fatalf("encode receipt %d (b): %v", i, err)
		}
		if !bytes.Equal(ea, eb) {
			t.Fatalf("receipt %d differs:\n a = %x\n b = %x", i, ea, eb)
		}
	}
}

// twoInputDriver returns a driver over the two-input batch of TestDriverReplayDeterminism and
// its receipt store.
func twoInputDriver(t *testing.T) (*Driver, *fakeReceiptStore) {
	t.Helper()
	d, _, rs := twoInputDriverStores(t)
	return d, rs
}

// twoInputDriverStores is twoInputDriver and also returns the
// bundle store.
func twoInputDriverStores(t *testing.T) (*Driver, *fakeBundleStore, *fakeReceiptStore) {
	t.Helper()
	contractID := hashN(2)
	src := hashN(1)
	inputs := []ledger.Input{
		ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
	}
	dom := &fakeDomain{steps: []fakeStep{
		{effects: withdrawalEffects(contractID, 0, assetN(1), u256N(10))},
		{effects: withdrawalEffects(contractID, 1, assetN(1), u256N(20))},
	}}
	bundles := newFakeBundleStore()
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, bundles)
	rs := cfg.Receipts.(*fakeReceiptStore)
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return d, bundles, rs
}

func TestDriverWritesReceiptSidecar(t *testing.T) {
	d, rs := twoInputDriver(t)
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if len(rs.puts) != 1 {
		t.Fatalf("receipt puts = %d, want 1", len(rs.puts))
	}
	p := rs.puts[0]
	if p.daHash != got.Commitment.DAHash {
		t.Fatalf("put daHash = %x, want %x", p.daHash, got.Commitment.DAHash)
	}
	if p.receiptRoot != got.Commitment.ReceiptRoot {
		t.Fatalf("put receiptRoot = %x, want %x", p.receiptRoot, got.Commitment.ReceiptRoot)
	}
	receipts, leaves, err := codec.DecodeReceiptSidecar(p.sidecar)
	if err != nil {
		t.Fatalf("DecodeReceiptSidecar: %v", err)
	}
	if !reflect.DeepEqual(receipts, got.Receipts) {
		t.Fatalf("sidecar receipts = %+v, want %+v", receipts, got.Receipts)
	}
	if codec.MerkleRoot(leaves) != got.Commitment.ReceiptRoot {
		t.Fatalf("sidecar leaves do not hash to ReceiptRoot")
	}
}

func TestDriverReceiptStoreError(t *testing.T) {
	d, rs := twoInputDriver(t)
	boom := errors.New("receipt disk full")
	rs.err = boom
	got, ok, err := d.NextBatch()
	if !errors.Is(err, boom) || !errors.Is(err, ErrStore) {
		t.Fatalf("NextBatch err = %v, want it to wrap %v and ErrStore", err, boom)
	}
	if ok {
		t.Fatalf("NextBatch ok = true on a receipt store error")
	}
	if !reflect.DeepEqual(got, Batch{}) {
		t.Fatalf("NextBatch returned a non-zero Batch on error")
	}
}

func TestDriverStoreErrorsAreErrStore(t *testing.T) {
	boom := errors.New("disk fault")
	cases := []struct {
		name   string
		inject func(b *fakeBundleStore, r *fakeReceiptStore)
	}{
		{"bundle put", func(b *fakeBundleStore, _ *fakeReceiptStore) { b.putErr = boom }},
		{"bundle get", func(b *fakeBundleStore, _ *fakeReceiptStore) { b.getErr = boom }},
		{"receipt put", func(_ *fakeBundleStore, r *fakeReceiptStore) { r.err = boom }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, bundles, rs := twoInputDriverStores(t)
			tc.inject(bundles, rs)
			got, ok, err := d.NextBatch()
			if ok || !reflect.DeepEqual(got, Batch{}) {
				t.Fatalf("NextBatch = %+v, ok=%v, want a zero batch and ok == false", got, ok)
			}
			if !errors.Is(err, ErrStore) || !errors.Is(err, boom) {
				t.Fatalf("err = %v, want it to wrap ErrStore and %v", err, boom)
			}
			if errors.Is(err, ErrDAHashMismatch) {
				t.Fatalf("err = %v, must not wrap ErrDAHashMismatch", err)
			}
		})
	}
}

func TestNewRejectsNilReceipts(t *testing.T) {
	cfg := testConfig(t, &fakeDomain{}, &fakeInputSource{}, newFakeBundleStore())
	cfg.Receipts = nil
	_, err := New(cfg)
	if err == nil || !strings.Contains(err.Error(), "Config.Receipts is nil") {
		t.Fatalf("New err = %v, want Config.Receipts is nil", err)
	}
}

// --- test 2: DAHash round-trip ---

func TestDriverDAHashRoundTripMismatch(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))}
	dom := &fakeDomain{steps: []fakeStep{{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}}}}
	bundles := newFakeBundleStore()
	bundles.flipByte = true
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, bundles)
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if !errors.Is(err, ErrDAHashMismatch) || errors.Is(err, ErrStore) {
		t.Fatalf("err = %v, want ErrDAHashMismatch and not ErrStore", err)
	}
	if ok {
		t.Fatalf("ok = true, want false")
	}
	if got.Bundle != nil || got.Receipts != nil {
		t.Fatalf("got non-zero Batch on mismatch: %+v", got)
	}
}

// --- test 4: slicing ---

func TestDriverSlicing(t *testing.T) {
	t.Run("MaxBatchInputsBoundary", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		const n = MaxBatchInputs + 1
		inputs := make([]ledger.Input, n)
		steps := make([]fakeStep, n)
		for i := 0; i < n; i++ {
			inputs[i] = ledgerInput(uint64(i), callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))
			steps[i] = fakeStep{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}}
		}
		dom := &fakeDomain{steps: steps}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b1, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch1: ok=%v err=%v", ok, err)
		}
		if len(b1.Receipts) != MaxBatchInputs {
			t.Fatalf("batch1 len = %d, want %d", len(b1.Receipts), MaxBatchInputs)
		}
		if b1.Commitment.BatchID != 100 {
			t.Fatalf("batch1 BatchID = %d, want 100", b1.Commitment.BatchID)
		}

		b2, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch2: ok=%v err=%v", ok, err)
		}
		if len(b2.Receipts) != 1 {
			t.Fatalf("batch2 len = %d, want 1", len(b2.Receipts))
		}
		if b2.Commitment.BatchID != 101 {
			t.Fatalf("batch2 BatchID = %d, want 101", b2.Commitment.BatchID)
		}
		if b2.Commitment.FirstInputSeq != MaxBatchInputs {
			t.Fatalf("batch2 FirstInputSeq = %d, want %d", b2.Commitment.FirstInputSeq, MaxBatchInputs)
		}
	})

	t.Run("NonContiguousDomainSubsequence", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		idxs := []uint64{5, 7, 9}
		inputs := make([]ledger.Input, len(idxs))
		steps := make([]fakeStep, len(idxs))
		for i, idx := range idxs {
			inputs[i] = ledgerInput(idx, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))
			steps[i] = fakeStep{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}}
		}
		dom := &fakeDomain{steps: steps}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		if got.Commitment.FirstInputSeq != 5 || got.Commitment.LastInputSeq != 9 {
			t.Fatalf("FirstInputSeq/LastInputSeq = %d/%d, want 5/9", got.Commitment.FirstInputSeq, got.Commitment.LastInputSeq)
		}
	})
}

// --- test 5: cap close and carry ---

func TestDriverCapCloseAndCarry(t *testing.T) {
	cap := new(big.Int).Lsh(big.NewInt(1), 255)

	t.Run("CombinedBreachCloseAndCarry", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		asset := assetN(1)
		aAmt := u256Big(new(big.Int).Sub(cap, big.NewInt(100)))
		bAmt := u256N(200)

		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
			ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{effects: withdrawalEffects(contractID, 0, asset, aAmt)},
			{effects: withdrawalEffects(contractID, 1, asset, bAmt)},
		}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		store := cfg.Store
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b1, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch1: ok=%v err=%v", ok, err)
		}
		if len(b1.Receipts) != 1 {
			t.Fatalf("batch1 len = %d, want 1 (B carried, unapplied)", len(b1.Receipts))
		}

		root, err := store.Root()
		if err != nil {
			t.Fatalf("Root: %v", err)
		}
		if root != b1.Commitment.PostStateRoot {
			t.Fatalf("Store.Root() = %x, want batch1 PostStateRoot %x (the carry must be unapplied)", root, b1.Commitment.PostStateRoot)
		}

		b2, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch2: ok=%v err=%v", ok, err)
		}
		if len(b2.Receipts) != 1 {
			t.Fatalf("batch2 len = %d, want 1", len(b2.Receipts))
		}
		if b2.Commitment.FirstInputSeq != 1 {
			t.Fatalf("batch2 FirstInputSeq = %d, want 1 (B, resumed at cap evaluation)", b2.Commitment.FirstInputSeq)
		}
	})

	t.Run("FirstEverInputAloneOverCapUnbatchable", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		asset := assetN(1)
		overAmt := u256Big(new(big.Int).Add(cap, big.NewInt(1)))

		inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))}
		dom := &fakeDomain{steps: []fakeStep{{effects: withdrawalEffects(contractID, 0, asset, overAmt)}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		_, ok, err := d.NextBatch()
		if ok {
			t.Fatalf("ok = true, want false")
		}
		if !errors.Is(err, ErrUnbatchable) {
			t.Fatalf("err = %v, want ErrUnbatchable", err)
		}
	})

	t.Run("CarriedAloneOverCapUnbatchable", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		asset := assetN(1)
		xAmt := u256N(1)
		overAmt := u256Big(new(big.Int).Add(cap, big.NewInt(1)))

		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
			ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{effects: withdrawalEffects(contractID, 0, assetN(2), xAmt)},
			{effects: withdrawalEffects(contractID, 1, asset, overAmt)},
		}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b1, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch1: ok=%v err=%v", ok, err)
		}
		if len(b1.Receipts) != 1 {
			t.Fatalf("batch1 len = %d, want 1", len(b1.Receipts))
		}

		_, ok, err = d.NextBatch()
		if ok {
			t.Fatalf("batch2: ok = true, want false")
		}
		if !errors.Is(err, ErrUnbatchable) {
			t.Fatalf("batch2 err = %v, want ErrUnbatchable", err)
		}
	})

	t.Run("MaxAssetsPerBatchCloseAndCarry", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		assets16 := make([]codec.AssetID, codec.MaxAssetsPerBatch)
		for i := range assets16 {
			assets16[i] = assetN(byte(i + 1))
		}
		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
			ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{effects: manyWithdrawalsEffects(contractID, 0, assets16, u256N(1))},
			{effects: withdrawalEffects(contractID, 1, assetN(200), u256N(1))},
		}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		b1, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch1: ok=%v err=%v", ok, err)
		}
		if len(b1.Receipts) != 1 {
			t.Fatalf("batch1 len = %d, want 1", len(b1.Receipts))
		}

		b2, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("batch2: ok=%v err=%v", ok, err)
		}
		if len(b2.Receipts) != 1 {
			t.Fatalf("batch2 len = %d, want 1", len(b2.Receipts))
		}
	})

	t.Run("RefundsExemptFromCap", func(t *testing.T) {
		src := hashN(1)
		asset := assetN(1)
		half := new(big.Int).Rsh(cap, 1)
		amtBig := new(big.Int).Add(half, big.NewInt(1))
		amt := u256Big(amtBig)

		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, hashN(2), asset, amt)),
			ledgerInput(1, callPayload(t, src, hashN(3), asset, amt)),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{effects: refundEffects(0, asset, amt)},
			{effects: refundEffects(1, asset, amt)},
		}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v (refunds must be exempt from the cap)", ok, err)
		}
		if len(got.Receipts) != 2 {
			t.Fatalf("len(Receipts) = %d, want 2", len(got.Receipts))
		}

		want := new(big.Int).Mul(amtBig, big.NewInt(2))
		var found bool
		for _, e := range got.Commitment.AssetFlowSummary {
			if e.Asset == asset {
				found = true
				got := new(big.Int).SetBytes(e.WithdrawalDebit[:])
				if got.Cmp(want) != 0 {
					t.Fatalf("WithdrawalDebit = %s, want %s", got, want)
				}
			}
		}
		if !found {
			t.Fatalf("no AssetFlowSummary entry for asset %x", asset)
		}
	})

	t.Run("LoneInputDepositNearCapU256Invariant", func(t *testing.T) {
		// A lone input's withdrawalDebit is at most its cap plus its deposit, here 2^255 +
		// (2^255 - 1) = 2^256 - 1: breach() must never reject this input for overflow.
		contractID := hashN(2)
		src := hashN(1)
		asset := assetN(1)
		depositAmt := u256Big(new(big.Int).Sub(cap, big.NewInt(1))) // 2^255 - 1

		inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, asset, depositAmt))}
		dom := &fakeDomain{steps: []fakeStep{{effects: domain.Effects{
			Status:     codec.StatusSuccess,
			ContractID: contractID,
			OutboxMessages: []codec.OutboxMessage{
				{SourceContract: contractID, InputIndex: 0, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: u256Big(cap)}},
				{SourceContract: types.Hash{}, InputIndex: 0, OutboxIndex: 1, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: depositAmt}},
			},
		}}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		if len(got.Receipts) != 1 {
			t.Fatalf("len(Receipts) = %d, want 1", len(got.Receipts))
		}

		want := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1)) // 2^256 - 1
		var found bool
		for _, e := range got.Commitment.AssetFlowSummary {
			if e.Asset == asset {
				found = true
				gotDebit := new(big.Int).SetBytes(e.WithdrawalDebit[:])
				if gotDebit.Cmp(want) != 0 {
					t.Fatalf("WithdrawalDebit = %s, want %s (2^256 - 1)", gotDebit, want)
				}
			}
		}
		if !found {
			t.Fatalf("no AssetFlowSummary entry for asset %x", asset)
		}
	})
}

func TestDriverUncappedWithdrawalAndRefund(t *testing.T) {
	maxU256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	asset := assetN(7)
	contractID := hashN(2)

	newDriver := func(t *testing.T, eff domain.Effects) *Driver {
		t.Helper()
		in := ledgerInput(0, callPayload(t, hashN(1), contractID, asset, u256N(2)))
		in.Ctx.Caps = allCaps(u256Big(maxU256))
		dom := &fakeDomain{steps: []fakeStep{{effects: eff}}}
		d, err := New(testConfig(t, dom, &fakeInputSource{inputs: []ledger.Input{in}}, newFakeBundleStore()))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return d
	}

	t.Run("faulted input builds", func(t *testing.T) {
		got, ok, err := newDriver(t, refundEffects(0, asset, u256N(2))).NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		if len(got.Receipts) != 1 || got.Receipts[0].Status != codec.StatusRuntimeFault {
			t.Fatalf("Receipts = %+v, want one RUNTIME_FAULT", got.Receipts)
		}
		var found bool
		for _, e := range got.Commitment.AssetFlowSummary {
			if e.Asset != asset {
				continue
			}
			found = true
			if e.DepositCredit != u256N(2) || e.WithdrawalDebit != u256N(2) {
				t.Fatalf("DepositCredit/WithdrawalDebit = %x/%x, want 2/2", e.DepositCredit, e.WithdrawalDebit)
			}
		}
		if !found {
			t.Fatalf("no AssetFlowSummary entry for asset %x", asset)
		}
	})

	t.Run("unbounded shape is unbatchable", func(t *testing.T) {
		eff := domain.Effects{
			Status:         codec.StatusSuccess,
			ContractID:     contractID,
			ClaimedDeposit: u256N(1),
			OutboxMessages: []codec.OutboxMessage{
				{SourceContract: contractID, InputIndex: 0, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: u256Big(maxU256)}},
				{SourceContract: types.Hash{}, InputIndex: 0, OutboxIndex: 1, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: u256N(1)}},
			},
		}
		_, ok, err := newDriver(t, eff).NextBatch()
		if ok || !errors.Is(err, ErrUnbatchable) {
			t.Fatalf("NextBatch: ok=%v err=%v, want ErrUnbatchable", ok, err)
		}
	})
}

// --- test 6: receipt fields ---

func TestDriverReceiptFields(t *testing.T) {
	t.Run("Failed", func(t *testing.T) {
		src := hashN(1)
		asset := assetN(1)
		depositAmt := u256N(500)
		inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, hashN(2), asset, depositAmt))}
		dom := &fakeDomain{steps: []fakeStep{{effects: refundEffects(0, asset, depositAmt)}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		rec := got.Receipts[0]
		if rec.StateDiffHash != (types.Hash{}) || rec.ReturnHash != (types.Hash{}) {
			t.Fatalf("StateDiffHash/ReturnHash = %x/%x, want zero", rec.StateDiffHash, rec.ReturnHash)
		}
		if rec.OutboxCount != 1 {
			t.Fatalf("OutboxCount = %d, want 1", rec.OutboxCount)
		}
		refundMsg, err := codec.OutboxMessage{SourceContract: types.Hash{}, InputIndex: 0, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: depositAmt}}.Encode()
		if err != nil {
			t.Fatalf("encode refund: %v", err)
		}
		wantRoot := codec.MerkleRoot([][]byte{refundMsg})
		if rec.OutboxRoot != wantRoot {
			t.Fatalf("OutboxRoot = %x, want %x", rec.OutboxRoot, wantRoot)
		}

		var found bool
		for _, e := range got.Commitment.AssetFlowSummary {
			if e.Asset == asset {
				found = true
				if e.DepositCredit != depositAmt {
					t.Fatalf("DepositCredit = %x, want %x", e.DepositCredit, depositAmt)
				}
			}
		}
		if !found {
			t.Fatalf("no AssetFlowSummary entry for asset %x (depositCredit regardless of status)", asset)
		}
	})

	t.Run("Revert", func(t *testing.T) {
		src := hashN(1)
		asset := assetN(1)
		depositAmt := u256N(500)
		data := bytes.Repeat([]byte{0x5A}, 40)
		eff := refundEffects(0, asset, depositAmt)
		eff.Status = codec.StatusRevert
		eff.AbortCode = 7
		eff.ReturnData = data
		inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, hashN(2), asset, depositAmt))}
		dom := &fakeDomain{steps: []fakeStep{{effects: eff}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		rec := got.Receipts[0]
		var wantRet types.Hash
		copy(wantRet[:], crypto.Hash(data))
		if rec.ReturnHash != wantRet {
			t.Fatalf("ReturnHash = %x, want %x", rec.ReturnHash, wantRet)
		}
		if rec.StateDiffHash != (types.Hash{}) || rec.EventRoot != (types.Hash{}) {
			t.Fatalf("StateDiffHash/EventRoot = %x/%x, want zero", rec.StateDiffHash, rec.EventRoot)
		}
		if rec.AbortCode != 7 {
			t.Fatalf("AbortCode = %d, want 7", rec.AbortCode)
		}

		decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
		if len(decoded) != 1 {
			t.Fatalf("len(decoded) = %d, want 1", len(decoded))
		}
		er, err := codec.DecodeExecutionResult(decoded[0].ExecutionResult, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("DecodeExecutionResult: %v", err)
		}
		if !bytes.Equal(er.ReturnData, data) {
			t.Fatalf("ExecutionResult.ReturnData = %x, want %x", er.ReturnData, data)
		}
		if er.PostStateRoot != er.PreStateRoot {
			t.Fatalf("PostStateRoot %x != PreStateRoot %x on a REVERT", er.PostStateRoot, er.PreStateRoot)
		}
	})

	t.Run("ReturnDataOutsideRevert", func(t *testing.T) {
		asset := assetN(1)
		depositAmt := u256N(500)
		eff := refundEffects(0, asset, depositAmt)
		eff.ReturnData = []byte{0x01}
		inputs := []ledger.Input{ledgerInput(0, callPayload(t, hashN(1), hashN(2), asset, depositAmt))}
		dom := &fakeDomain{steps: []fakeStep{{effects: eff}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, ok, err := d.NextBatch(); ok || !errors.Is(err, ErrEffectsInvariant) {
			t.Fatalf("NextBatch: ok=%v err=%v, want ErrEffectsInvariant", ok, err)
		}
	})

	t.Run("OversizedRevert", func(t *testing.T) {
		asset := assetN(1)
		depositAmt := u256N(500)
		eff := refundEffects(0, asset, depositAmt)
		eff.Status = codec.StatusRevert
		eff.AbortCode = 7
		eff.ReturnData = make([]byte, codec.MaxReturnData+1)
		if err := checkNonSuccessInvariant(eff); err != nil {
			t.Fatalf("checkNonSuccessInvariant = %v, want nil", err)
		}
		inputs := []ledger.Input{ledgerInput(0, callPayload(t, hashN(1), hashN(2), asset, depositAmt))}
		dom := &fakeDomain{steps: []fakeStep{{effects: eff}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, ok, err := d.NextBatch(); ok || !errors.Is(err, codec.ErrLimitExceeded) {
			t.Fatalf("NextBatch: ok=%v err=%v, want codec.ErrLimitExceeded", ok, err)
		}
	})

	t.Run("Success", func(t *testing.T) {
		src := hashN(1)
		contractID := hashN(2)
		diff := []domain.StateDiffEntry{{Path: pathN(1), Value: []byte("v")}}
		eff := domain.Effects{
			Status:     codec.StatusSuccess,
			ContractID: contractID,
			CodeHash:   hashN(3),
			StateDiff:  diff,
			ReturnData: []byte("ret"),
		}
		inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))}
		dom := &fakeDomain{steps: []fakeStep{{effects: eff}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		got, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		rec := got.Receipts[0]
		wantSD, err := codec.StateDiffHash([]codec.StateDiffEntry{{Key: diff[0].Path, Value: diff[0].Value}}, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("StateDiffHash: %v", err)
		}
		if rec.StateDiffHash != wantSD {
			t.Fatalf("StateDiffHash = %x, want %x", rec.StateDiffHash, wantSD)
		}
		wantRet := codec.ReturnHash([]byte("ret"))
		if rec.ReturnHash != wantRet {
			t.Fatalf("ReturnHash = %x, want %x", rec.ReturnHash, wantRet)
		}

		// diff[0].Path is written but never read (the fake's step has
		// no reads), so its witness must still carry a pre-state proof
		// for it.
		decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
		if len(decoded) != 1 {
			t.Fatalf("len(decoded) = %d, want 1", len(decoded))
		}
		var proof []byte
		var found bool
		for _, w := range decoded[0].Witnesses {
			if w.DerivedKey == diff[0].Path {
				proof = w.Proof
				found = true
			}
		}
		if !found {
			t.Fatalf("no witness for the written-but-never-read path %x", diff[0].Path)
		}
		absent, err := trie.VerifyAbsenceByPath(got.Commitment.PreStateRoot, diff[0].Path, proof)
		if err != nil {
			t.Fatalf("VerifyAbsenceByPath: %v", err)
		}
		if !absent {
			t.Fatalf("VerifyAbsenceByPath = false, want true")
		}
	})
}

// --- test 6b: partial claim asset flow ---

// TestDriverPartialClaimAssetFlow drives one payable CallL2 whose
// contract claims 400 of a 1000 deposit and checks that DepositCredit -
// WithdrawalDebit on the batch's AssetFlowSummary equals the claim.
func TestDriverPartialClaimAssetFlow(t *testing.T) {
	asset := assetN(1)
	deposit := u256N(1000)
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, hashN(1), hashN(2), asset, deposit))}
	eff := domain.Effects{
		Status:         codec.StatusSuccess,
		ContractID:     hashN(2),
		ClaimedDeposit: u256N(400),
		OutboxMessages: []codec.OutboxMessage{
			{SourceContract: types.Hash{}, InputIndex: 0, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: asset, Amount: u256N(600)}},
		},
	}
	dom := &fakeDomain{steps: []fakeStep{{effects: eff}}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	summary := got.Commitment.AssetFlowSummary
	if len(summary) != 1 {
		t.Fatalf("len(AssetFlowSummary) = %d, want 1", len(summary))
	}
	e := summary[0]
	if e.Asset != asset {
		t.Fatalf("AssetFlowSummary[0].Asset = %x, want %x", e.Asset, asset)
	}
	if e.DepositCredit != deposit {
		t.Fatalf("DepositCredit = %x, want %x", e.DepositCredit, deposit)
	}
	if e.WithdrawalDebit != u256N(600) {
		t.Fatalf("WithdrawalDebit = %x, want %x", e.WithdrawalDebit, u256N(600))
	}
	credit := new(big.Int).SetBytes(e.DepositCredit[:])
	debit := new(big.Int).SetBytes(e.WithdrawalDebit[:])
	if net := new(big.Int).Sub(credit, debit); net.Cmp(big.NewInt(400)) != 0 {
		t.Fatalf("DepositCredit - WithdrawalDebit = %s, want the claim 400", net)
	}
}

// --- test 7: unknown kind ---

func TestDriverUnknownKind(t *testing.T) {
	src := hashN(1)
	payload := unsupportedPayload(9, src)
	inputs := []ledger.Input{ledgerInput(0, payload)}
	dom := &fakeDomain{steps: []fakeStep{{effects: domain.Effects{Status: codec.StatusUnsupportedOperation}}}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}

	wantPrefix := payload[:33]
	rec := got.Receipts[0]
	wantHash := hashOf(crypto.Hash(wantPrefix))
	if rec.InputHash != wantHash {
		t.Fatalf("InputHash = %x, want %x", rec.InputHash, wantHash)
	}

	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if !bytes.Equal(decoded[0].InputData, wantPrefix) {
		t.Fatalf("bundle inputData = %x, want %x", decoded[0].InputData, wantPrefix)
	}
}

// TestDriverBundlesChunkedPayload checks that a kind-8 input's assembled
// payload, which the input source carries as SourceData, reaches the
// bundle record's ChunkData.
func TestDriverBundlesChunkedPayload(t *testing.T) {
	payload := bytes.Repeat([]byte{0x5}, 4096)
	raw, err := codec.Input{SourceAccountBlockHash: hashN(1), Args: codec.ChunkedInputFinalizeArgs{
		TargetContract: hashN(2), PlasmaLimit: 100, PayloadHash: hashN(3), TotalSize: uint64(len(payload)),
	}}.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("encode input: %v", err)
	}
	in := ledgerInput(0, raw)
	in.Ctx.SourceData = payload
	dom := &fakeDomain{steps: []fakeStep{{effects: domain.Effects{Status: codec.StatusSuccess}}}}
	d, err := New(testConfig(t, dom, &fakeInputSource{inputs: []ledger.Input{in}}, newFakeBundleStore()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(decoded) != 1 || !bytes.Equal(decoded[0].ChunkData, payload) {
		t.Fatalf("bundle ChunkData does not equal the input's SourceData")
	}
}

// TestDriverClaimedDepositExceedsAmount drives a fake domain.Domain that returns a SUCCESS
// Effects with ClaimedDeposit above the input's own deposit_amount — a shape plugins/wasm's
// own step 4 already rejects before it ever reaches the Driver, so this exercises the driver's
// defense-in-depth checkClaimedDeposit directly rather than through the real plugin.
func TestDriverClaimedDepositExceedsAmount(t *testing.T) {
	src := hashN(1)
	contractID := hashN(2)
	asset := assetN(1)
	depositAmt := u256N(100)
	claimed := u256N(101)
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, asset, depositAmt))}
	dom := &fakeDomain{steps: []fakeStep{
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID, ClaimedDeposit: claimed}},
	}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	_, ok, err := d.NextBatch()
	if ok {
		t.Fatalf("NextBatch: ok = true, want false")
	}
	if !errors.Is(err, ErrEffectsInvariant) {
		t.Fatalf("NextBatch err = %v, want ErrEffectsInvariant", err)
	}
	if !strings.Contains(err.Error(), "ClaimedDeposit exceeds the input's deposit_amount") {
		t.Fatalf("NextBatch err = %v, want the claimed-deposit invariant", err)
	}
}

func TestCheckEffects(t *testing.T) {
	refund := func(mut func(*codec.OutboxMessage)) domain.Effects {
		eff := refundEffects(0, assetN(1), u256N(100))
		mut(&eff.OutboxMessages[0])
		return eff
	}
	revertWithRefund := refundEffects(0, assetN(1), u256N(100))
	revertWithRefund.Status = codec.StatusRevert
	revertWithRefund.AbortCode = 7
	revertWithRefund.ReturnData = []byte("r")
	contractContent := withdrawalEffects(hashN(2), 0, assetN(1), u256N(5))
	contractContent.ClaimedDeposit = u256N(100)
	contractContent.StateDiff = []domain.StateDiffEntry{{Path: pathN(1), Value: []byte("v")}}
	contractContent.Events = []codec.Event{{ContractID: hashN(2)}}
	contractContent.ReturnData = []byte("r")
	twoRefunds := refundEffects(0, assetN(1), u256N(100))
	twoRefunds.OutboxMessages = append(twoRefunds.OutboxMessages, twoRefunds.OutboxMessages[0])
	twoRefunds.OutboxMessages[1].OutboxIndex = 1

	// successRefund is a SUCCESS that claims 40 of a 100 deposit and
	// owes the remaining 60, after one contract message.
	successRefund := func(mut func(*domain.Effects)) domain.Effects {
		eff := withdrawalEffects(hashN(2), 0, assetN(1), u256N(5))
		eff.ClaimedDeposit = u256N(40)
		eff.OutboxMessages = append(eff.OutboxMessages, codec.OutboxMessage{
			InputIndex:  0,
			OutboxIndex: 1,
			Target:      codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: assetN(1), Amount: u256N(60)},
		})
		if mut != nil {
			mut(&eff)
		}
		return eff
	}
	refundFirst := successRefund(func(e *domain.Effects) {
		e.OutboxMessages[0], e.OutboxMessages[1] = e.OutboxMessages[1], e.OutboxMessages[0]
	})
	refundFirst.OutboxMessages[0].OutboxIndex, refundFirst.OutboxMessages[1].OutboxIndex = 0, 1

	for _, tc := range []struct {
		name    string
		eff     domain.Effects
		deposit codec.U256
		reason  string
	}{
		{"revert with state diff", domain.Effects{Status: codec.StatusRevert, StateDiff: []domain.StateDiffEntry{{Path: pathN(1), Value: []byte("v")}}}, u256N(100), "non-empty StateDiff/Events"},
		{"runtime fault with event", domain.Effects{Status: codec.StatusRuntimeFault, Events: []codec.Event{{ContractID: hashN(2)}}}, u256N(100), "non-empty StateDiff/Events"},
		{"runtime fault with return data", domain.Effects{Status: codec.StatusRuntimeFault, ReturnData: []byte{1}}, u256N(100), "non-empty ReturnData outside REVERT"},
		{"revert with claimed deposit", domain.Effects{Status: codec.StatusRevert, ClaimedDeposit: u256N(1)}, u256N(100), "non-zero ClaimedDeposit"},
		{"out of gas with abort code", domain.Effects{Status: codec.StatusOutOfGas, AbortCode: 7}, u256N(100), "non-zero AbortCode outside REVERT"},
		{"outbox message is not a withdrawal", domain.Effects{Status: codec.StatusRevert, OutboxMessages: []codec.OutboxMessage{{Target: codec.L2Delivery{TargetContract: hashN(2)}}}}, u256N(100), "outbox message is not an L1Withdrawal"},
		{"refund outbox index", refund(func(m *codec.OutboxMessage) { m.OutboxIndex = 1 }), u256N(100), "refund OutboxIndex != 0"},
		{"refund source contract", refund(func(m *codec.OutboxMessage) { m.SourceContract = hashN(2) }), u256N(100), "refund SourceContract != zero"},
		{"two refunds", twoRefunds, u256N(100), "more than one outbox message"},
		{"success claims above deposit", domain.Effects{Status: codec.StatusSuccess, ClaimedDeposit: u256N(101)}, u256N(100), "ClaimedDeposit exceeds the input's deposit_amount"},
		{"success claims with no deposit", domain.Effects{Status: codec.StatusSuccess, ClaimedDeposit: u256N(1)}, codec.U256{}, "ClaimedDeposit exceeds the input's deposit_amount"},
		{"runtime fault with refund", refundEffects(0, assetN(1), u256N(100)), u256N(100), ""},
		{"revert with refund, abort code and return data", revertWithRefund, u256N(100), ""},
		{"success with contract content", contractContent, u256N(100), ""},
		{"success claims the deposit", domain.Effects{Status: codec.StatusSuccess, ClaimedDeposit: u256N(100)}, u256N(100), ""},
		{"success with a refund after a contract message", successRefund(nil), u256N(100), ""},
		{"success claiming 40 with the refund of 60 alone", successRefund(func(e *domain.Effects) { e.OutboxMessages = e.OutboxMessages[1:]; e.OutboxMessages[0].OutboxIndex = 0 }), u256N(100), ""},
		{"deployer-shaped success claiming 0 with the full refund", successRefund(func(e *domain.Effects) {
			e.ClaimedDeposit = codec.U256{}
			e.OutboxMessages = e.OutboxMessages[1:]
			e.OutboxMessages[0].OutboxIndex = 0
			e.OutboxMessages[0].Target = codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: assetN(1), Amount: u256N(100)}
		}), u256N(100), ""},

		{"bare revert owes the deposit", domain.Effects{Status: codec.StatusRevert}, u256N(100), "no refund for a deposit remainder"},
		{"bare revert with no deposit", domain.Effects{Status: codec.StatusRevert}, codec.U256{}, ""},
		{"revert refunds a zero deposit", refundEffects(0, assetN(1), u256N(1)), codec.U256{}, "refund for a zero remainder"},
		{"success claims below deposit with no refund", domain.Effects{Status: codec.StatusSuccess, ClaimedDeposit: u256N(40)}, u256N(100), "no refund for a deposit remainder"},
		{"success claims all and refunds", successRefund(func(e *domain.Effects) { e.ClaimedDeposit = u256N(100) }), u256N(100), "refund for a zero remainder"},
		{"refund is not last", refundFirst, u256N(100), "refund is not the last outbox message"},
		{"success refund outbox index", successRefund(func(e *domain.Effects) { e.OutboxMessages[1].OutboxIndex = 0 }), u256N(100), "refund OutboxIndex 0, want 1"},
		{"refund input index", refund(func(m *codec.OutboxMessage) { m.InputIndex = 9 }), u256N(100), "refund InputIndex 9, want 0"},
		{"refund recipient", refund(func(m *codec.OutboxMessage) {
			m.Target = codec.L1Withdrawal{RecipientL1: types.Address{2}, Asset: assetN(1), Amount: u256N(100)}
		}), u256N(100), "refund recipient"},
		{"refund asset", refund(func(m *codec.OutboxMessage) {
			m.Target = codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: assetN(2), Amount: u256N(100)}
		}), u256N(100), "refund asset"},
		{"refund amount", refund(func(m *codec.OutboxMessage) {
			m.Target = codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: assetN(1), Amount: u256N(99)}
		}), u256N(100), "refund amount"},
		{"refund payload", refund(func(m *codec.OutboxMessage) { m.Payload = []byte{1} }), u256N(100), "refund payload of 1 bytes"},
		{"success refund is not a withdrawal", successRefund(func(e *domain.Effects) { e.OutboxMessages[1].Target = codec.L2Delivery{TargetContract: hashN(2)} }), u256N(100), "refund is not an L1Withdrawal"},
		{"success ends with a zero-source burn", successRefund(func(e *domain.Effects) {
			e.OutboxMessages[1].Target = codec.L1Burn{Asset: assetN(1), Amount: u256N(60)}
		}), u256N(100), "refund is not an L1Withdrawal"},
		{"two success refunds", successRefund(func(e *domain.Effects) { e.OutboxMessages = append(e.OutboxMessages, e.OutboxMessages[1]) }), u256N(100), "refund is not the last outbox message"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := domain.InputContext{GlobalInputIndex: 0, L1Sender: types.Address{1}}
			args := codec.CallL2Args{DepositAsset: assetN(1), DepositAmount: tc.deposit}
			err := CheckEffects(tc.eff, ctx, args)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("CheckEffects = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ErrEffectsInvariant) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("CheckEffects = %v, want ErrEffectsInvariant containing %q", err, tc.reason)
			}
		})
	}

	t.Run("an input of no defined kind owes no refund", func(t *testing.T) {
		ctx := domain.InputContext{L1Sender: types.Address{1}}
		if err := CheckEffects(domain.Effects{Status: codec.StatusRevert}, ctx, nil); err != nil {
			t.Fatalf("CheckEffects = %v, want nil", err)
		}
	})
}

// TestCheckEffectsByInputKind holds the refund rule to each kind's own
// deposit: a Deposit owes its deposit, and a BuyStorage or chunked
// finalize carries none.
func TestCheckEffectsByInputKind(t *testing.T) {
	ctx := domain.InputContext{GlobalInputIndex: 0, L1Sender: types.Address{1}}
	fullRefund := refundEffects(0, assetN(1), u256N(100))
	for _, tc := range []struct {
		name   string
		eff    domain.Effects
		args   codec.InputArgs
		reason string
	}{
		{"deposit refunded in full", fullRefund, codec.DepositArgs{DepositAsset: assetN(1), DepositAmount: u256N(100)}, ""},
		{"deposit bare success", domain.Effects{Status: codec.StatusSuccess}, codec.DepositArgs{DepositAsset: assetN(1), DepositAmount: u256N(100)}, "no refund for a deposit remainder"},
		{"deposit refunded to the wrong asset", fullRefund, codec.DepositArgs{DepositAsset: assetN(2), DepositAmount: u256N(100)}, "refund asset"},
		{"deposit bare revert", domain.Effects{Status: codec.StatusRevert}, codec.DepositArgs{DepositAsset: assetN(1), DepositAmount: u256N(100)}, "no refund for a deposit remainder"},
		{"buy storage bare revert", domain.Effects{Status: codec.StatusRevert}, codec.BuyStorageArgs{ContractID: hashN(2), Bytes: 1}, ""},
		{"buy storage with a refund", fullRefund, codec.BuyStorageArgs{ContractID: hashN(2), Bytes: 1}, "refund for a zero remainder"},
		{"chunked finalize bare success", domain.Effects{Status: codec.StatusSuccess}, codec.ChunkedInputFinalizeArgs{TargetContract: hashN(2)}, ""},
		{"chunked finalize with a refund", fullRefund, codec.ChunkedInputFinalizeArgs{TargetContract: hashN(2)}, "refund for a zero remainder"},
		{"undefined kind with a refund", fullRefund, nil, "refund for a zero remainder"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckEffects(tc.eff, ctx, tc.args)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("CheckEffects = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, ErrEffectsInvariant) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("CheckEffects = %v, want ErrEffectsInvariant containing %q", err, tc.reason)
			}
		})
	}
}

// --- tests 11-13: source error classes ---

func TestDriverReorgNothingAccumulated(t *testing.T) {
	reorgErr := &ledger.ReorgError{Height: 5, Want: hashN(1), Got: hashN(2)}
	fsrc := &fakeInputSource{errTail: reorgErr, permanent: true}
	cfg := testConfig(t, &fakeDomain{}, fsrc, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	_, ok, err := d.NextBatch()
	if ok {
		t.Fatalf("ok = true, want false")
	}
	var re *ledger.ReorgError
	if !errors.As(err, &re) {
		t.Fatalf("errors.As(err, *ledger.ReorgError) = false, err = %v", err)
	}
}

func TestDriverReorgMidBatch(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	inputs := []ledger.Input{
		ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		ledgerInput(2, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
	}
	dom := &fakeDomain{steps: []fakeStep{
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
	}}
	reorgErr := &ledger.ReorgError{Height: 9, Want: hashN(3), Got: hashN(4)}
	fsrc := &fakeInputSource{inputs: inputs, errTail: reorgErr, permanent: true}
	cfg := testConfig(t, dom, fsrc, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	_, ok, err := d.NextBatch()
	if ok {
		t.Fatalf("ok = true, want false")
	}
	var re *ledger.ReorgError
	if !errors.As(err, &re) {
		t.Fatalf("errors.As(err, *ledger.ReorgError) = false, err = %v", err)
	}
}

// TestDriverReorgThenReused drives a Driver into a *ledger.ReorgError, then calls NextBatch
// again on the same instance and confirms it fails closed with ErrDriverReorged rather than
// silently caching a stale root past the external rollback the Driver cannot observe.
func TestDriverReorgThenReused(t *testing.T) {
	reorgErr := &ledger.ReorgError{Height: 5, Want: hashN(1), Got: hashN(2)}
	fsrc := &fakeInputSource{errTail: reorgErr, permanent: true}
	cfg := testConfig(t, &fakeDomain{}, fsrc, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, ok, err := d.NextBatch(); ok {
		t.Fatalf("first NextBatch: ok = true, want false (err = %v)", err)
	} else {
		var re *ledger.ReorgError
		if !errors.As(err, &re) {
			t.Fatalf("first NextBatch err classified as *ledger.ReorgError = false, err = %v", err)
		}
	}

	_, ok, err := d.NextBatch()
	if ok {
		t.Fatalf("second NextBatch: ok = true, want false")
	}
	if !errors.Is(err, ErrDriverReorged) {
		t.Fatalf("second NextBatch err = %v, want ErrDriverReorged", err)
	}
}

func TestDriverSourceErrorMidBatch(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	inputs := []ledger.Input{
		ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		ledgerInput(2, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
	}
	dom := &fakeDomain{steps: []fakeStep{
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
	}}
	plainErr := errors.New("transient read failure")
	fsrc := &fakeInputSource{inputs: inputs, errTail: plainErr, permanent: true}
	cfg := testConfig(t, dom, fsrc, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v, want a closed batch with a nil error", ok, err)
	}
	if len(got.Receipts) != 3 {
		t.Fatalf("len(Receipts) = %d, want 3", len(got.Receipts))
	}

	_, ok, err = d.NextBatch()
	if ok {
		t.Fatalf("second NextBatch: ok = true, want false")
	}
	if !errors.Is(err, plainErr) {
		t.Fatalf("second NextBatch err = %v, want it to wrap the re-presented error", err)
	}
}

// --- test 11: accessor released before Apply ---

// TestDriverReleasesAccessor proves every accessor computeRecord hands to a domain's Apply is
// released by the time NextBatch returns, in both its success and error paths. The accessor is
// released before any Store.Apply call runs: computeRecord's defer acc.Release() executes
// before finishApply's Store.Apply, since a defer in computeRecord fires when computeRecord
// returns, which is always before finishApply is called. That ordering, not this test, is what
// rules out a clone on the driver's path; a reviewer confirms it by checking the defer's
// placement in computeRecord directly.
func TestDriverReleasesAccessor(t *testing.T) {
	t.Run("batch", func(t *testing.T) {
		contractID := hashN(2)
		src := hashN(1)
		p := pathN(3)
		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
			ledgerInput(1, unsupportedPayload(9, src)),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{reads: []trie.Path{p}, effects: domain.Effects{
				Status:     codec.StatusSuccess,
				ContractID: contractID,
				StateDiff:  []domain.StateDiffEntry{{Path: p, Value: []byte("v1")}},
			}},
			{effects: domain.Effects{Status: codec.StatusRuntimeFault}},
		}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		if _, ok, err := d.NextBatch(); err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		if len(dom.accs) != 2 {
			t.Fatalf("len(dom.accs) = %d, want 2", len(dom.accs))
		}
		for i, acc := range dom.accs {
			if _, _, err := acc.Read(p); !errors.Is(err, state.ErrAccessorReleased) {
				t.Fatalf("accs[%d].Read after NextBatch: err = %v, want ErrAccessorReleased", i, err)
			}
		}
	})

	t.Run("apply error", func(t *testing.T) {
		src := hashN(1)
		applyErr := errors.New("domain apply failed")
		inputs := []ledger.Input{ledgerInput(0, unsupportedPayload(9, src))}
		dom := &fakeDomain{steps: []fakeStep{{applyErr: applyErr}}}
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}

		if _, _, err := d.NextBatch(); err == nil {
			t.Fatalf("NextBatch: err = nil, want an error")
		}
		if len(dom.accs) != 1 {
			t.Fatalf("len(dom.accs) = %d, want 1", len(dom.accs))
		}
		if _, _, err := dom.accs[0].Read(pathN(1)); !errors.Is(err, state.ErrAccessorReleased) {
			t.Fatalf("accs[0].Read after NextBatch: err = %v, want ErrAccessorReleased", err)
		}
	})
}

// --- witness forms ---

func TestDriverWitnessForms(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	p1, p2, p3, p4, p5 := pathN(1), pathN(2), pathN(3), pathN(4), pathN(5)
	v1 := bytes.Repeat([]byte{0x01}, 16384)
	v3 := bytes.Repeat([]byte{0x03}, 16384)

	eff := domain.Effects{
		Status:     codec.StatusSuccess,
		ContractID: contractID,
		CodeHash:   hashN(3),
		StateDiff: []domain.StateDiffEntry{
			{Path: p3, Value: []byte("new")},
			{Path: p5, Value: []byte("new")},
		},
	}
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))}
	dom := &fakeDomain{steps: []fakeStep{{lens: []trie.Path{p1}, reads: []trie.Path{p2, p4}, effects: eff}}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	if _, err := cfg.Store.Apply([]domain.StateDiffEntry{{Path: p1, Value: v1}, {Path: p2, Value: []byte("v")}, {Path: p3, Value: v3}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	proofs := map[trie.Path][]byte{}
	for _, p := range []trie.Path{p1, p2, p3, p4, p5} {
		_, _, proof, err := cfg.Store.Prove(p)
		if err != nil {
			t.Fatalf("Prove: %v", err)
		}
		proofs[p] = proof
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil || len(decoded) != 1 {
		t.Fatalf("DecodeBundle: %v, %d records", err, len(decoded))
	}

	want := []codec.WitnessEntry{
		{DerivedKey: p1, Form: codec.WitnessLengthAndHash, ValueLen: 16384, ValueHash: types.NewHash(v1)},
		{DerivedKey: p2, Form: codec.WitnessValue, Value: []byte("v")},
		{DerivedKey: p3, Form: codec.WitnessLengthAndHash, ValueLen: 16384, ValueHash: types.NewHash(v3)},
		{DerivedKey: p4, Form: codec.WitnessAbsent},
		{DerivedKey: p5, Form: codec.WitnessAbsent},
	}
	ws := decoded[0].Witnesses
	if len(ws) != len(want) {
		t.Fatalf("got %d witnesses, want %d", len(ws), len(want))
	}
	for i, w := range want {
		g := ws[i]
		if g.DerivedKey != w.DerivedKey || g.Form != w.Form || !bytes.Equal(g.Value, w.Value) ||
			(g.Value == nil) != (w.Value == nil) || g.ValueLen != w.ValueLen || g.ValueHash != w.ValueHash {
			t.Errorf("witness %d: got form %d len %d hash %x value %x, want form %d len %d hash %x value %x",
				i, g.Form, g.ValueLen, g.ValueHash, g.Value, w.Form, w.ValueLen, w.ValueHash, w.Value)
		}
		if !bytes.Equal(g.Proof, proofs[w.DerivedKey]) {
			t.Errorf("witness %d: proof is not the pre-state proof of %x", i, w.DerivedKey)
		}
	}
}

func TestDriverWitnessFormsOfWrittenAndEmptyKeys(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	rw, wOnly, del, delRead, empty, emptyRead, absentDel := pathN(11), pathN(12), pathN(13), pathN(14), pathN(15), pathN(16), pathN(17)

	eff := domain.Effects{
		Status:     codec.StatusSuccess,
		ContractID: contractID,
		CodeHash:   hashN(3),
		StateDiff: []domain.StateDiffEntry{
			{Path: rw, Value: []byte("new")},
			{Path: wOnly, Value: []byte("new")},
			{Path: del, Value: nil},
			{Path: delRead, Value: nil},
			{Path: absentDel, Value: nil},
		},
	}
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))}
	// rw is read twice, delRead and emptyRead are read, empty is only length-checked.
	dom := &fakeDomain{steps: []fakeStep{{
		lens:    []trie.Path{empty},
		reads:   []trie.Path{rw, rw, delRead, emptyRead},
		effects: eff,
	}}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	seed := []domain.StateDiffEntry{
		{Path: rw, Value: []byte("old")}, {Path: wOnly, Value: []byte("old")},
		{Path: del, Value: []byte("gone")}, {Path: delRead, Value: []byte("gone")},
		{Path: empty, Value: []byte{}}, {Path: emptyRead, Value: []byte{}},
	}
	if _, err := cfg.Store.Apply(seed); err != nil {
		t.Fatalf("seed: %v", err)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil || len(decoded) != 1 {
		t.Fatalf("DecodeBundle: %v, %d records", err, len(decoded))
	}

	want := map[trie.Path]codec.WitnessEntry{
		rw:        {Form: codec.WitnessValue, Value: []byte("old")},
		wOnly:     {Form: codec.WitnessLengthAndHash, ValueLen: 3, ValueHash: types.NewHash([]byte("old"))},
		del:       {Form: codec.WitnessLengthAndHash, ValueLen: 4, ValueHash: types.NewHash([]byte("gone"))},
		delRead:   {Form: codec.WitnessValue, Value: []byte("gone")},
		empty:     {Form: codec.WitnessLengthAndHash, ValueLen: 0, ValueHash: types.NewHash(nil)},
		emptyRead: {Form: codec.WitnessValue, Value: []byte{}},
		absentDel: {Form: codec.WitnessAbsent},
	}
	ws := decoded[0].Witnesses
	if len(ws) != len(want) {
		t.Fatalf("got %d witnesses, want %d", len(ws), len(want))
	}
	for _, g := range ws {
		w, ok := want[g.DerivedKey]
		if !ok {
			t.Fatalf("unexpected witness for %x", g.DerivedKey)
		}
		if g.Form != w.Form || !bytes.Equal(g.Value, w.Value) || (g.Value == nil) != (w.Value == nil) ||
			g.ValueLen != w.ValueLen || g.ValueHash != w.ValueHash {
			t.Errorf("witness %x: got form %d len %d hash %x value %x, want form %d len %d hash %x value %x",
				g.DerivedKey, g.Form, g.ValueLen, g.ValueHash, g.Value, w.Form, w.ValueLen, w.ValueHash, w.Value)
		}
	}
}

// --- withdrawal caps ---

func TestDriverHighestPerInputCap(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	asset := assetN(1)

	// run feeds one withdrawal per input, each input carrying its own cap for asset.
	run := func(t *testing.T, caps, amounts []uint64) *Driver {
		t.Helper()
		inputs := make([]ledger.Input, len(caps))
		steps := make([]fakeStep, len(caps))
		for i := range caps {
			inputs[i] = ledgerInput(uint64(i), callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))
			inputs[i].Ctx.Caps = allCaps(u256N(caps[i]))
			steps[i] = fakeStep{effects: withdrawalEffects(contractID, uint64(i), asset, u256N(amounts[i]))}
		}
		cfg := testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return d
	}

	t.Run("HigherCapFirst", func(t *testing.T) {
		d := run(t, []uint64{150, 100}, []uint64{60, 60})
		b, ok, err := d.NextBatch()
		if err != nil || !ok || len(b.Receipts) != 2 {
			t.Fatalf("NextBatch: ok=%v err=%v receipts=%d, want one batch of 2", ok, err, len(b.Receipts))
		}
	})

	t.Run("HigherCapSecond", func(t *testing.T) {
		d := run(t, []uint64{100, 150}, []uint64{60, 60})
		b, ok, err := d.NextBatch()
		if err != nil || !ok || len(b.Receipts) != 2 {
			t.Fatalf("NextBatch: ok=%v err=%v receipts=%d, want one batch of 2", ok, err, len(b.Receipts))
		}
	})

	t.Run("AboveHighestCloses", func(t *testing.T) {
		d := run(t, []uint64{100, 150}, []uint64{60, 100})
		b1, ok, err := d.NextBatch()
		if err != nil || !ok || len(b1.Receipts) != 1 {
			t.Fatalf("batch1: ok=%v err=%v receipts=%d, want 1", ok, err, len(b1.Receipts))
		}
		b2, ok, err := d.NextBatch()
		if err != nil || !ok || b2.Commitment.FirstInputSeq != 1 {
			t.Fatalf("batch2: ok=%v err=%v FirstInputSeq=%d, want 1", ok, err, b2.Commitment.FirstInputSeq)
		}
	})

	t.Run("UnconfiguredZeroAmount", func(t *testing.T) {
		d := run(t, []uint64{0}, []uint64{0})
		b, ok, err := d.NextBatch()
		if err != nil || !ok || len(b.Receipts) != 1 {
			t.Fatalf("NextBatch: ok=%v err=%v receipts=%d, want 1", ok, err, len(b.Receipts))
		}
		for _, e := range b.Commitment.AssetFlowSummary {
			if e.Asset == asset {
				t.Fatalf("AssetFlowSummary has an entry for asset %x, want none", asset)
			}
		}
	})
}

func TestDriverCapsPerAsset(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	caps := capFunc(func(a codec.AssetID) (codec.U256, error) {
		if a == assetN(2) {
			return u256N(50), nil
		}
		return u256N(100), nil
	})

	inputs := make([]ledger.Input, 2)
	for i := range inputs {
		inputs[i] = ledgerInput(uint64(i), callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))
		inputs[i].Ctx.Caps = caps
	}
	steps := []fakeStep{
		{effects: manyWithdrawalsEffects(contractID, 0, []codec.AssetID{assetN(1), assetN(2)}, u256N(40))},
		{effects: withdrawalEffects(contractID, 1, assetN(2), u256N(20))},
	}
	d, err := New(testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	b1, ok, err := d.NextBatch()
	if err != nil || !ok || len(b1.Receipts) != 1 {
		t.Fatalf("batch1: ok=%v err=%v receipts=%d, want 1", ok, err, len(b1.Receipts))
	}
	b2, ok, err := d.NextBatch()
	if err != nil || !ok || b2.Commitment.FirstInputSeq != 1 {
		t.Fatalf("batch2: ok=%v err=%v FirstInputSeq=%d, want 1", ok, err, b2.Commitment.FirstInputSeq)
	}
}

func TestDriverCapLookup(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	errCap := errors.New("cap source down")

	next := func(t *testing.T, caps domain.CapLookup, eff domain.Effects, deposit codec.U256) (Batch, bool, error) {
		t.Helper()
		in := ledgerInput(0, callPayload(t, src, contractID, assetN(1), deposit))
		in.Ctx.Caps = caps
		cfg := testConfig(t, &fakeDomain{steps: []fakeStep{{effects: eff}}}, &fakeInputSource{inputs: []ledger.Input{in}}, newFakeBundleStore())
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return d.NextBatch()
	}

	t.Run("LookupError", func(t *testing.T) {
		_, ok, err := next(t, capFunc(func(codec.AssetID) (codec.U256, error) { return codec.U256{}, errCap }),
			withdrawalEffects(contractID, 0, assetN(1), u256N(1)), codec.U256{})
		if ok || !errors.Is(err, errCap) {
			t.Fatalf("ok=%v err=%v, want false and errCap", ok, err)
		}
	})

	t.Run("NilCapsWithContractWithdrawal", func(t *testing.T) {
		_, ok, err := next(t, nil, withdrawalEffects(contractID, 0, assetN(1), u256N(1)), codec.U256{})
		if ok || err == nil {
			t.Fatalf("ok=%v err=%v, want false and an error", ok, err)
		}
	})

	t.Run("RefundNeedsNoCap", func(t *testing.T) {
		b, ok, err := next(t, nil, refundEffects(0, assetN(1), u256N(1)), u256N(1))
		if err != nil || !ok || len(b.Receipts) != 1 {
			t.Fatalf("ok=%v err=%v receipts=%d, want a batch of 1", ok, err, len(b.Receipts))
		}
	})
}

// bundleCheckingReceipts fails a Put unless the bundle for the same DAHash is already stored.
type bundleCheckingReceipts struct {
	bundles BundleStore
	puts    int
}

func (s *bundleCheckingReceipts) Put(daHash, _ types.Hash, _ []byte) error {
	if _, err := s.bundles.Get(daHash); err != nil {
		return fmt.Errorf("receipt put before its bundle: %w", err)
	}
	s.puts++
	return nil
}

func TestDriverWritesSidecarAfterBundle(t *testing.T) {
	contractID := hashN(2)
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, hashN(1), contractID, codec.AssetID{}, codec.U256{}))}
	dom := &fakeDomain{steps: []fakeStep{{effects: withdrawalEffects(contractID, 0, assetN(1), u256N(10))}}}
	bundles := newFakeBundleStore()
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, bundles)
	rs := &bundleCheckingReceipts{bundles: bundles}
	cfg.Receipts = rs
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, ok, err := d.NextBatch(); err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if rs.puts != 1 {
		t.Fatalf("receipt puts = %d, want 1", rs.puts)
	}
}

// wantApplyProgress is the log of n inputs, each applied and then
// reported, in input order.
func wantApplyProgress(n int) []string {
	var out []string
	for i := 0; i < n; i++ {
		out = append(out, fmt.Sprintf("apply %d", i), fmt.Sprintf("progress %d", i))
	}
	return out
}

func TestDriverReportsEachExecutedInput(t *testing.T) {
	record := func(log *[]string) func(uint64) {
		return func(i uint64) { *log = append(*log, fmt.Sprintf("progress %d", i)) }
	}

	t.Run("two batches", func(t *testing.T) {
		f := newAligned(t, seq(0, 64)...)
		var log []string
		f.dom.log = &log
		f.cfg.OnApplied = record(&log)
		d, err := New(f.cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		for i, n := range []int{MaxBatchInputs, 1} {
			b, ok, err := d.NextBatch()
			if err != nil || !ok || len(b.Receipts) != n {
				t.Fatalf("batch %d: ok=%v err=%v receipts=%d, want %d", i, ok, err, len(b.Receipts), n)
			}
		}
		if want := wantApplyProgress(65); !reflect.DeepEqual(log, want) {
			t.Fatalf("log = %v, want %v", log, want)
		}
	})

	t.Run("cap close and carry", func(t *testing.T) {
		cap := new(big.Int).Lsh(big.NewInt(1), 255)
		contractID, src, asset := hashN(2), hashN(1), assetN(1)
		inputs := []ledger.Input{
			ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
			ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		}
		dom := &fakeDomain{steps: []fakeStep{
			{effects: withdrawalEffects(contractID, 0, asset, u256Big(new(big.Int).Sub(cap, big.NewInt(100))))},
			{effects: withdrawalEffects(contractID, 1, asset, u256N(200))},
		}}
		var log []string
		dom.log = &log
		cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
		cfg.OnApplied = record(&log)
		d, err := New(cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		for i := 0; i < 2; i++ {
			if b, ok, err := d.NextBatch(); err != nil || !ok || len(b.Receipts) != 1 {
				t.Fatalf("batch %d: ok=%v err=%v", i, ok, err)
			}
		}
		if want := wantApplyProgress(2); !reflect.DeepEqual(log, want) {
			t.Fatalf("log = %v, want %v", log, want)
		}
	})

	t.Run("aligned batch", func(t *testing.T) {
		f := newAligned(t, 0, 1, 2)
		var log []string
		f.dom.log = &log
		f.cfg.OnApplied = record(&log)
		d, err := New(f.cfg)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if _, ok, err := d.NextBatchTo(2); err != nil || !ok {
			t.Fatalf("NextBatchTo: ok=%v err=%v", ok, err)
		}
		if want := wantApplyProgress(3); !reflect.DeepEqual(log, want) {
			t.Fatalf("log = %v, want %v", log, want)
		}
	})
}

// --- check-byte close and carry ---

// checkBytesDriver returns a driver over three inputs that each lens
// the 16384-byte key pathN(0x80) and read an absent key, so each
// record carries one form 2 witness and one kind 2 absence proof that
// ends at the 16384-byte leaf.
func checkBytesDriver(t *testing.T) *Driver {
	t.Helper()
	contractID := hashN(2)
	src := hashN(1)
	var inputs []ledger.Input
	var steps []fakeStep
	for i := 0; i < 3; i++ {
		inputs = append(inputs, ledgerInput(uint64(i), callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})))
		steps = append(steps, fakeStep{
			lens:    []trie.Path{pathN(0x80)},
			reads:   []trie.Path{pathN(byte(0x10 + i))},
			effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID},
		})
	}
	cfg := testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	if _, err := cfg.Store.Apply([]domain.StateDiffEntry{{Path: pathN(0x80), Value: bytes.Repeat([]byte{0x80}, 16384)}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return d
}

func TestDriverCheckBytesCloseAndCarry(t *testing.T) {
	ref, ok, err := checkBytesDriver(t).NextBatch()
	if err != nil || !ok {
		t.Fatalf("reference NextBatch: ok=%v err=%v", ok, err)
	}
	recs, err := codec.DecodeBundle(ref.Bundle, codec.Phase1RuntimeConfig())
	if err != nil || len(recs) != 3 {
		t.Fatalf("reference DecodeBundle: %v, %d records", err, len(recs))
	}
	var c [3]uint64
	for i, rec := range recs {
		rec.ExecutionResult = nil
		c[i] = checkBytes(rec, codec.Phase1RuntimeConfig())
		if want := codec.BundleRecordSize(rec) + 32768 + 16384 + 16384; c[i] != want {
			t.Fatalf("record %d: checkBytes = %d, want %d", i, c[i], want)
		}
	}

	// next returns the next batch's input count and first input seq.
	next := func(t *testing.T, d *Driver) (int, uint64) {
		t.Helper()
		b, ok, err := d.NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		return len(b.Receipts), b.Commitment.FirstInputSeq
	}

	t.Run("closes before the input that passes the budget", func(t *testing.T) {
		d := checkBytesDriver(t)
		d.maxCheckBytes = c[0] + c[1]
		if n, first := next(t, d); n != 2 || first != 0 {
			t.Fatalf("batch 1: %d inputs from %d, want 2 from 0", n, first)
		}
		if n, first := next(t, d); n != 1 || first != 2 {
			t.Fatalf("batch 2: %d inputs from %d, want 1 from 2", n, first)
		}
	})

	t.Run("one byte under", func(t *testing.T) {
		d := checkBytesDriver(t)
		d.maxCheckBytes = c[0] + c[1] - 1
		for i := uint64(0); i < 3; i++ {
			if n, first := next(t, d); n != 1 || first != i {
				t.Fatalf("batch %d: %d inputs from %d, want 1 from %d", i+1, n, first, i)
			}
		}
	})

	t.Run("a lone input over the budget forms its own batch", func(t *testing.T) {
		d := checkBytesDriver(t)
		d.maxCheckBytes = 1
		for i := uint64(0); i < 3; i++ {
			if n, first := next(t, d); n != 1 || first != i {
				t.Fatalf("batch %d: %d inputs from %d, want 1 from %d", i+1, n, first, i)
			}
		}
		if b, ok, err := d.NextBatch(); ok || err != nil || len(b.Receipts) != 0 {
			t.Fatalf("drained NextBatch = ok=%v err=%v, want (Batch{}, false, nil)", ok, err)
		}
	})
}

// burnMsg is one L1Burn outbox message from src.
func burnMsg(src types.Hash, idx uint64, outbox uint32, asset codec.AssetID, amount codec.U256) codec.OutboxMessage {
	return codec.OutboxMessage{SourceContract: src, InputIndex: idx, OutboxIndex: outbox, Target: codec.L1Burn{Asset: asset, Amount: amount}}
}

// burnEffects is a SUCCESS Effects from contractID around msgs.
func burnEffects(contractID types.Hash, msgs ...codec.OutboxMessage) domain.Effects {
	return domain.Effects{Status: codec.StatusSuccess, ContractID: contractID, OutboxMessages: msgs}
}

// burnDriver returns a driver over one input per effects, each input
// carrying caps when it is not nil.
func burnDriver(t *testing.T, caps capFunc, effects ...domain.Effects) *Driver {
	t.Helper()
	src, contractID := hashN(1), hashN(2)
	inputs := make([]ledger.Input, len(effects))
	steps := make([]fakeStep, len(effects))
	for i, e := range effects {
		inputs[i] = ledgerInput(uint64(i), callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))
		if caps != nil {
			inputs[i].Ctx.Caps = caps
		}
		steps[i] = fakeStep{effects: e}
	}
	d, err := New(testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore()))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return d
}

func TestDriverCountsBurns(t *testing.T) {
	contractID := hashN(2)
	asset := assetN(1)

	debitEffects := func() domain.Effects {
		e := withdrawalEffects(contractID, 0, asset, u256N(5))
		e.OutboxMessages = append(e.OutboxMessages, burnMsg(contractID, 0, 1, asset, u256N(7)))
		return e
	}

	t.Run("debit", func(t *testing.T) {
		b, ok, err := burnDriver(t, nil, debitEffects()).NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		sum := b.Commitment.AssetFlowSummary
		if len(sum) != 1 || sum[0].Asset != asset || sum[0].WithdrawalDebit != u256N(12) {
			t.Fatalf("AssetFlowSummary = %+v, want one entry for asset 1 with WithdrawalDebit 12", sum)
		}
	})

	t.Run("the cap closes the batch", func(t *testing.T) {
		d := burnDriver(t, allCaps(u256N(10)),
			burnEffects(contractID, burnMsg(contractID, 0, 0, asset, u256N(6))),
			burnEffects(contractID, burnMsg(contractID, 1, 0, asset, u256N(6))))
		for i := 0; i < 2; i++ {
			b, ok, err := d.NextBatch()
			if err != nil || !ok || len(b.Receipts) != 1 {
				t.Fatalf("batch %d: ok=%v err=%v receipts=%d, want one input", i+1, ok, err, len(b.Receipts))
			}
		}
	})

	t.Run("a zero-source burn is refused as a refund", func(t *testing.T) {
		d := burnDriver(t, allCaps(u256N(10)),
			burnEffects(contractID, burnMsg(types.Hash{}, 0, 0, asset, u256N(6))))
		_, ok, err := d.NextBatch()
		if ok || !errors.Is(err, ErrEffectsInvariant) || !strings.Contains(err.Error(), "refund for a zero remainder") {
			t.Fatalf("NextBatch: ok=%v err=%v, want false and ErrEffectsInvariant for a zero remainder", ok, err)
		}
	})

	t.Run("the cap lookup asks for the burn's asset", func(t *testing.T) {
		var seen []codec.AssetID
		caps := capFunc(func(a codec.AssetID) (codec.U256, error) {
			seen = append(seen, a)
			return codec.U256{0x80}, nil
		})
		d := burnDriver(t, caps, burnEffects(contractID, burnMsg(contractID, 0, 0, assetN(2), u256N(1))))
		if _, ok, err := d.NextBatch(); err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		if len(seen) != 1 || seen[0] != assetN(2) {
			t.Fatalf("cap lookup saw %v, want [%v]", seen, assetN(2))
		}
	})

	t.Run("hand-off", func(t *testing.T) {
		b, ok, err := burnDriver(t, nil, debitEffects()).NextBatch()
		if err != nil || !ok {
			t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
		}
		ws, err := Withdrawals(b.Bundle, b.Commitment.OutboxRoot)
		if err != nil || len(ws) != 2 {
			t.Fatalf("Withdrawals: %d entries, err=%v, want 2", len(ws), err)
		}
		for i, w := range ws {
			if err := codec.VerifyMerkleProof(b.Commitment.OutboxRoot, w.Message, w.Proof); err != nil {
				t.Fatalf("entry %d proof: %v", i, err)
			}
		}
		m, err := codec.DecodeOutboxMessage(ws[1].Message)
		if err != nil {
			t.Fatalf("decode entry 1: %v", err)
		}
		if burn, isBurn := m.Target.(codec.L1Burn); !isBurn || burn.Amount != u256N(7) {
			t.Fatalf("entry 1 target = %+v, want an L1Burn of 7", m.Target)
		}
	})
}

// outboxEffects is a SUCCESS Effects from contractID with n messages of
// target at outbox indices 0 to n-1.
func outboxEffects(contractID types.Hash, idx uint64, n int, target codec.OutboxTarget) domain.Effects {
	msgs := make([]codec.OutboxMessage, n)
	for i := range msgs {
		msgs[i] = codec.OutboxMessage{SourceContract: contractID, InputIndex: idx, OutboxIndex: uint32(i), Target: target}
	}
	return domain.Effects{Status: codec.StatusSuccess, ContractID: contractID, OutboxMessages: msgs}
}

func TestDriverSealsOnHandOffCount(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)

	wide := codec.Phase1RuntimeConfig()
	wide.MaxOutboxPerExecution = 3000
	wide.MaxExecutionResult = constants.MaxRuntimeValueCeiling

	withdraw := codec.L1Withdrawal{RecipientL1: types.Address{1}, Asset: assetN(1), Amount: u256N(1)}
	burn := codec.L1Burn{Asset: assetN(1), Amount: u256N(1)}
	delivery := codec.L2Delivery{TargetContract: hashN(9)}

	driver := func(t *testing.T, target codec.OutboxTarget, counts ...int) *Driver {
		t.Helper()
		inputs := make([]ledger.Input, len(counts))
		steps := make([]fakeStep, len(counts))
		for i, n := range counts {
			inputs[i] = ledgerInput(uint64(i), callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))
			inputs[i].Ctx.RuntimeConfig = wide
			steps[i] = fakeStep{effects: outboxEffects(contractID, uint64(i), n, target)}
		}
		d, err := New(testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore()))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return d
	}

	// wantBatches checks the input count of each NextBatch, then that
	// the driver is drained.
	wantBatches := func(t *testing.T, d *Driver, want ...int) {
		t.Helper()
		for i, w := range want {
			b, ok, err := d.NextBatch()
			if err != nil || !ok {
				t.Fatalf("batch %d: ok=%v err=%v", i+1, ok, err)
			}
			if len(b.Receipts) != w {
				t.Fatalf("batch %d holds %d inputs, want %d", i+1, len(b.Receipts), w)
			}
		}
		if _, ok, err := d.NextBatch(); ok || err != nil {
			t.Fatalf("drained NextBatch: ok=%v err=%v", ok, err)
		}
	}

	t.Run("closes before the input that passes the bound", func(t *testing.T) {
		wantBatches(t, driver(t, withdraw, 1000, 1000, 1000, 1000, 1000), 2, 2, 1)
	})

	t.Run("burns count", func(t *testing.T) {
		wantBatches(t, driver(t, burn, 1000, 1000, 1000), 2, 1)
	})

	t.Run("kind 0 messages do not count", func(t *testing.T) {
		wantBatches(t, driver(t, delivery, 1000, 1000, 1000), 3)
	})

	t.Run("a lone input above the bound forms its own batch", func(t *testing.T) {
		wantBatches(t, driver(t, withdraw, 2200, 2200), 1, 1)
	})

	t.Run("NextBatchTo ignores it", func(t *testing.T) {
		d := driver(t, withdraw, 1000, 1000, 1000)
		b, ok, err := d.NextBatchTo(2)
		if err != nil || !ok || len(b.Receipts) != 3 {
			t.Fatalf("NextBatchTo(2): ok=%v err=%v receipts=%d, want one batch of 3", ok, err, len(b.Receipts))
		}
	})
}

// raisedRuntimeConfig is the Phase 1 config with the bounds that let a
// 300 KiB chunked payload, 4097 bytes of return data and a 1025-byte
// event through.
func raisedRuntimeConfig() codec.RuntimeConfig {
	c := codec.Phase1RuntimeConfig()
	c.MaxCallPayload = 8193
	c.MaxReturnData = 4097
	c.MaxEventDataSize = 1025
	c.MaxChunkedPayload = 512 << 10
	return c
}

// TestDriverRunsEachInputUnderItsConfig builds one batch from an input
// under the Phase 1 config and a kind-8 input under a raised one, and
// checks that the batch encodes, stores and re-reads under both.
func TestDriverRunsEachInputUnderItsConfig(t *testing.T) {
	raised := raisedRuntimeConfig()
	contractID := hashN(2)

	in1 := ledgerInput(0, callPayload(t, hashN(1), contractID, codec.AssetID{}, codec.U256{}))

	chunk := make([]byte, 300<<10)
	raw, err := codec.Input{SourceAccountBlockHash: hashN(4), Args: codec.ChunkedInputFinalizeArgs{
		TargetContract: contractID, PlasmaLimit: 100, PayloadHash: hashN(3), TotalSize: uint64(len(chunk)),
	}}.Encode(raised)
	if err != nil {
		t.Fatalf("encode input: %v", err)
	}
	in2 := ledgerInput(1, raw)
	in2.Ctx.RuntimeConfig = raised
	in2.Ctx.SourceData = chunk

	returnData := bytes.Repeat([]byte{0x7}, 4097)
	dom := &fakeDomain{steps: []fakeStep{
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
		{effects: domain.Effects{
			Status:     codec.StatusSuccess,
			ContractID: contractID,
			ReturnData: returnData,
			Events:     []codec.Event{{ContractID: contractID, InputIndex: 1, Data: make([]byte, 1025)}},
		}},
	}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: []ledger.Input{in1, in2}}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	b, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if len(b.Receipts) != 2 {
		t.Fatalf("batch holds %d records, want 2", len(b.Receipts))
	}
	widest := codec.WidestRuntimeConfig()
	decoded, err := codec.DecodeBundle(b.Bundle, widest)
	if err != nil || len(decoded) != 2 {
		t.Fatalf("DecodeBundle: %v, %d records", err, len(decoded))
	}
	result, err := codec.DecodeExecutionResult(decoded[1].ExecutionResult, widest)
	if err != nil {
		t.Fatalf("DecodeExecutionResult: %v", err)
	}
	if !bytes.Equal(result.ReturnData, returnData) {
		t.Fatalf("record 2 return data is %d bytes, want %d", len(result.ReturnData), len(returnData))
	}

	puts := cfg.Receipts.(*fakeReceiptStore).puts
	sidecar := puts[len(puts)-1].sidecar
	recs, err := Records(b.Commitment, b.Bundle, sidecar, b.Fees)
	if err != nil || len(recs) != 2 {
		t.Fatalf("Records: %v, %d records", err, len(recs))
	}
	ws, err := Withdrawals(b.Bundle, b.Commitment.OutboxRoot)
	if err != nil || len(ws) != 0 {
		t.Fatalf("Withdrawals = %d, %v, want none", len(ws), err)
	}
}

// TestCheckBytesUsesEachInputsConfig closes a batch before an input
// whose own max_execution_result raises its check bytes.
func TestCheckBytesUsesEachInputsConfig(t *testing.T) {
	phase1 := codec.Phase1RuntimeConfig()
	wide := phase1
	wide.MaxExecutionResult = 64 << 10

	// run builds every batch over two callPayload inputs, the second
	// under cfg2, and returns the batch count.
	run := func(t *testing.T, cfg2 codec.RuntimeConfig) int {
		t.Helper()
		contractID := hashN(2)
		mk := func(i uint64, cfg codec.RuntimeConfig) ledger.Input {
			in := ledgerInput(i, callPayload(t, hashN(1), contractID, codec.AssetID{}, codec.U256{}))
			in.Ctx.RuntimeConfig = cfg
			return in
		}
		steps := []fakeStep{
			{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
			{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
		}
		d, err := New(testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: []ledger.Input{mk(0, phase1), mk(1, cfg2)}}, newFakeBundleStore()))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		var sum uint64
		ref, ok, err := func() (Batch, bool, error) {
			rd, err := New(testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: []ledger.Input{mk(0, phase1), mk(1, phase1)}}, newFakeBundleStore()))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			return rd.NextBatch()
		}()
		if err != nil || !ok {
			t.Fatalf("reference NextBatch: ok=%v err=%v", ok, err)
		}
		recs, err := codec.DecodeBundle(ref.Bundle, codec.WidestRuntimeConfig())
		if err != nil {
			t.Fatalf("DecodeBundle: %v", err)
		}
		for _, rec := range recs {
			rec.ExecutionResult = nil
			sum += checkBytes(rec, phase1)
		}
		d.maxCheckBytes = sum
		n := 0
		for {
			_, ok, err := d.NextBatch()
			if err != nil {
				t.Fatalf("NextBatch: %v", err)
			}
			if !ok {
				return n
			}
			n++
		}
	}

	if n := run(t, phase1); n != 1 {
		t.Fatalf("both inputs under Phase 1 made %d batches, want 1", n)
	}
	if n := run(t, wide); n != 2 {
		t.Fatalf("input 2 under a wider max_execution_result made %d batches, want 2", n)
	}
}
