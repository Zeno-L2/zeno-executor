package batch

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"github.com/zenon-network/go-zenon/vm/embedded/implementation"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// --- test 3: absent read produces a verifiable non-inclusion witness ---

func TestBuilderAbsentReadWitness(t *testing.T) {
	src := hashN(1)
	contractID := hashN(2)
	absent := pathN(5)

	inputs := []ledger.Input{ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{}))}
	dom := &fakeDomain{steps: []fakeStep{
		{reads: []trie.Path{absent}, effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
	}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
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
	if len(decoded) != 1 {
		t.Fatalf("len(decoded) = %d, want 1", len(decoded))
	}

	var proof []byte
	var found bool
	for _, w := range decoded[0].Witnesses {
		if w.DerivedKey == absent {
			proof = w.Proof
			found = true
		}
	}
	if !found {
		t.Fatalf("no witness for the absent path %x", absent)
	}

	ok, err = trie.VerifyAbsenceByPath(got.Commitment.PreStateRoot, absent, proof)
	if err != nil {
		t.Fatalf("VerifyAbsenceByPath: %v", err)
	}
	if !ok {
		t.Fatalf("VerifyAbsenceByPath = false, want true")
	}
}

// --- witness Value: present, present-empty, absent ---

func TestBuilderWitnessValuePresentPresentEmptyAbsent(t *testing.T) {
	src := hashN(1)
	contractID := hashN(2)
	present := pathN(6)
	presentEmpty := pathN(7)
	absent := pathN(8)

	inputs := []ledger.Input{
		ledgerInput(0, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
		ledgerInput(1, callPayload(t, src, contractID, codec.AssetID{}, codec.U256{})),
	}
	dom := &fakeDomain{steps: []fakeStep{
		{effects: domain.Effects{
			Status:     codec.StatusSuccess,
			ContractID: contractID,
			StateDiff: []domain.StateDiffEntry{
				{Path: present, Value: []byte("v")},
				{Path: presentEmpty, Value: []byte{}},
			},
		}},
		{reads: []trie.Path{present, presentEmpty, absent}, effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}},
	}}
	cfg := testConfig(t, dom, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if len(got.Receipts) != 2 {
		t.Fatalf("len(Receipts) = %d, want 2", len(got.Receipts))
	}

	decoded, err := codec.DecodeBundle(got.Bundle, codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(decoded) != 2 {
		t.Fatalf("len(decoded) = %d, want 2", len(decoded))
	}

	values := map[trie.Path][]byte{}
	for _, w := range decoded[1].Witnesses {
		values[w.DerivedKey] = w.Value
	}

	if v, ok := values[present]; !ok || !bytes.Equal(v, []byte("v")) {
		t.Fatalf("present witness Value = %v, want %q", v, "v")
	}
	if v, ok := values[presentEmpty]; !ok || v == nil || len(v) != 0 {
		t.Fatalf("present-empty witness Value = %v, want non-nil zero-length", v)
	}
	if v, ok := values[absent]; !ok || v != nil {
		t.Fatalf("absent witness Value = %v, want nil", v)
	}
}

// --- test 10: two-asset summary ---

func TestBuilderTwoAssetSummary(t *testing.T) {
	contractID := hashN(2)
	src := hashN(1)
	assetA := assetN(1)
	assetB := assetN(2)

	inputs := []ledger.Input{
		ledgerInput(0, callPayload(t, src, contractID, assetA, u256N(50))),
		ledgerInput(1, callPayload(t, src, contractID, assetB, u256N(30))),
	}
	// Input 0: a deposit in assetA plus a contract withdrawal in assetA (merged into one
	// entry). Input 1: a deposit in assetB alone.
	dom := &fakeDomain{steps: []fakeStep{
		{effects: claiming(withdrawalEffects(contractID, 0, assetA, u256N(5)), u256N(50))},
		{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID, ClaimedDeposit: u256N(30)}},
	}}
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
	if len(summary) != 2 {
		t.Fatalf("len(AssetFlowSummary) = %d, want 2: %+v", len(summary), summary)
	}
	if bytes.Compare(summary[0].Asset[:], summary[1].Asset[:]) >= 0 {
		t.Fatalf("summary not ascending by asset bytes: %+v", summary)
	}
	if summary[0].Asset != assetA {
		t.Fatalf("summary[0].Asset = %x, want assetA %x", summary[0].Asset, assetA)
	}
	if summary[0].DepositCredit != u256N(50) {
		t.Fatalf("summary[0].DepositCredit = %x, want %x", summary[0].DepositCredit, u256N(50))
	}
	if summary[0].WithdrawalDebit != u256N(5) {
		t.Fatalf("summary[0].WithdrawalDebit = %x, want %x (merged with the deposit contribution)", summary[0].WithdrawalDebit, u256N(5))
	}
	if summary[1].Asset != assetB {
		t.Fatalf("summary[1].Asset = %x, want assetB %x", summary[1].Asset, assetB)
	}
	if summary[1].DepositCredit != u256N(30) {
		t.Fatalf("summary[1].DepositCredit = %x, want %x", summary[1].DepositCredit, u256N(30))
	}

	if _, err := summary.Encode(); err != nil {
		t.Fatalf("AssetFlowSummary.Encode: %v", err)
	}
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
	data, err := definition.ABISettlement.PackMethod(definition.SettlementSubmitBatchMethodName, enc)
	if err != nil {
		t.Fatalf("PackMethod: %v", err)
	}
	method := &implementation.SettlementSubmitBatchMethod{MethodName: definition.SettlementSubmitBatchMethodName}
	return method.ValidateSendBlock(&nom.AccountBlock{Address: c.ExecutorID, Amount: big.NewInt(0), Data: data})
}

// feeBatch builds one batch of SUCCESS inputs whose fees are fees.
func feeBatch(t *testing.T, fees []uint64) Batch {
	t.Helper()
	inputs := make([]ledger.Input, len(fees))
	steps := make([]fakeStep, len(fees))
	for i, fee := range fees {
		contractID := hashN(byte(10 + i))
		inputs[i] = ledgerInput(uint64(i), callPayload(t, hashN(byte(1+i)), contractID, codec.AssetID{}, codec.U256{}))
		inputs[i].Fee = u256N(fee)
		steps[i] = fakeStep{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}}
	}
	cfg := testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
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

func TestBuilderFeeTotal(t *testing.T) {
	got := feeBatch(t, []uint64{0, 5, 300})
	if want := u256N(305); got.Commitment.FeeTotal != want {
		t.Fatalf("FeeTotal = %x, want %x", got.Commitment.FeeTotal, want)
	}

	enc, err := got.Commitment.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	dec, err := codec.DecodeBatchCommitment(enc)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if dec.FeeTotal != got.Commitment.FeeTotal {
		t.Fatalf("decoded FeeTotal = %x, want %x", dec.FeeTotal, got.Commitment.FeeTotal)
	}

	if err := settlementValidates(t, got.Commitment); err != nil {
		t.Fatalf("Settlement validation: %v", err)
	}

	if zero := feeBatch(t, []uint64{0, 0}); zero.Commitment.FeeTotal != (codec.U256{}) {
		t.Fatalf("FeeTotal of fee-free inputs = %x, want zero", zero.Commitment.FeeTotal)
	}
}

func TestBuilderFeeTotalAboveU256FailsTheBatch(t *testing.T) {
	inputs := make([]ledger.Input, 2)
	steps := make([]fakeStep, 2)
	for i := range inputs {
		contractID := hashN(byte(10 + i))
		inputs[i] = ledgerInput(uint64(i), callPayload(t, hashN(byte(1+i)), contractID, codec.AssetID{}, codec.U256{}))
		steps[i] = fakeStep{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: contractID}}
	}
	for j := range inputs[0].Fee {
		inputs[0].Fee[j] = 0xff
	}
	inputs[1].Fee = u256N(1)
	cfg := testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if got, ok, err := d.NextBatch(); err == nil {
		t.Fatalf("NextBatch = %+v, ok=%v, want an error for a fee total above 2^256-1", got.Commitment.FeeTotal, ok)
	}
}

func TestBuilderFeeTotalAtFullWidthIsExact(t *testing.T) {
	inputs := []ledger.Input{ledgerInput(0, callPayload(t, hashN(1), hashN(10), codec.AssetID{}, codec.U256{}))}
	for j := range inputs[0].Fee {
		inputs[0].Fee[j] = 0xff
	}
	steps := []fakeStep{{effects: domain.Effects{Status: codec.StatusSuccess, ContractID: hashN(10)}}}
	cfg := testConfig(t, &fakeDomain{steps: steps}, &fakeInputSource{inputs: inputs}, newFakeBundleStore())
	d, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, ok, err := d.NextBatch()
	if err != nil || !ok {
		t.Fatalf("NextBatch: ok=%v err=%v", ok, err)
	}
	if got.Commitment.FeeTotal != inputs[0].Fee {
		t.Fatalf("FeeTotal = %x, want %x", got.Commitment.FeeTotal, inputs[0].Fee)
	}
	if err := settlementValidates(t, got.Commitment); err != nil {
		t.Fatalf("Settlement validation: %v", err)
	}
}

func TestCheckBytes(t *testing.T) {
	cfg := codec.Phase1RuntimeConfig()
	store := openTestStore(t)
	leaf := bytes.Repeat([]byte{0x80}, 1000)
	if _, err := store.Apply([]domain.StateDiffEntry{{Path: pathN(0x80), Value: leaf}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	prove := func(s *state.Store, p trie.Path) []byte {
		t.Helper()
		_, _, proof, err := s.Prove(p)
		if err != nil {
			t.Fatalf("Prove: %v", err)
		}
		return proof
	}
	absentProof := prove(store, pathN(0x01))
	presentProof := prove(store, pathN(0x80))

	t.Run("counts the record, the result bound, form 2 values and absence leaves", func(t *testing.T) {
		br := codec.BundleInputRecord{
			InputData: []byte("input-0"),
			Witnesses: []codec.WitnessEntry{
				{DerivedKey: pathN(0x01), Form: codec.WitnessAbsent, Proof: absentProof},
				{DerivedKey: pathN(0x80), Form: codec.WitnessLengthAndHash, ValueLen: 1000, ValueHash: types.NewHash(leaf), Proof: presentProof},
				{DerivedKey: pathN(0x90), Form: codec.WitnessValue, Value: []byte("abc"), Proof: presentProof},
			},
		}
		withResult := br
		withResult.ExecutionResult = make([]byte, cfg.MaxExecutionResult)
		enc, err := codec.EncodeBundle([]codec.BundleInputRecord{withResult}, cfg)
		if err != nil {
			t.Fatalf("EncodeBundle: %v", err)
		}
		if got, want := checkBytes(br, cfg), uint64(len(enc))+1000+1000; got != want {
			t.Fatalf("checkBytes = %d, want %d", got, want)
		}
	})

	t.Run("absence leaf length", func(t *testing.T) {
		if got := absenceLeafLen(absentProof); got != 1000 {
			t.Fatalf("kind 2 proof: %d, want 1000", got)
		}
		if got := absenceLeafLen(presentProof); got != 0 {
			t.Fatalf("kind 1 proof: %d, want 0", got)
		}
		if got := absenceLeafLen(prove(openTestStore(t), pathN(0x01))); got != 0 {
			t.Fatalf("kind 0 proof: %d, want 0", got)
		}
	})
}
