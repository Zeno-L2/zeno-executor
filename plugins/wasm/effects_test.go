package wasm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"reflect"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/state"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// testContractID, testCodeHash and testL1Sender are the fixture identities every effects_test
// settlement is built from.
var (
	testContractID = types.Hash{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	testCodeHash   = types.Hash{9, 9, 9, 9}
	testL1Sender   = types.Address{5, 5, 5, 5, 5}
	testOtherHash  = types.Hash{0xAA, 0xBB, 0xCC}
)

// u256 packs v into the low bytes of a big-endian U256.
func u256(v uint64) codec.U256 {
	var out codec.U256
	binary.BigEndian.PutUint64(out[24:], v)
	return out
}

// baseSettlement is the fixture settlement every effects_test builds on: GlobalInputIndex 42,
// a 1000-unit deposit, a 1,000,000-gas budget and a quota leaf holding 1 MiB purchased and
// nothing used.
func baseSettlement() settlement {
	return settlement{
		ContractID:       testContractID,
		CodeHash:         testCodeHash,
		GlobalInputIndex: 42,
		L1Sender:         testL1Sender,
		DepositAsset:     codec.AssetID{},
		DepositAmount:    u256(1000),
		GasBudget:        1_000_000,
		State: &mapState{values: map[domain.Path][]byte{
			derive(testContractID, keyQuota): encodeQuota(1<<20, 0),
		}},
		Caps:          capFunc(func(codec.AssetID) (codec.U256, error) { return codec.U256{0x80}, nil }),
		RuntimeConfig: codec.Phase1RuntimeConfig(),
	}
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

// capRecorder is a domain.CapLookup that records each call's assets and answers v for every
// asset.
type capRecorder struct {
	v     codec.U256
	calls [][]codec.AssetID
}

func (r *capRecorder) MaxBatchWithdrawals(assets []codec.AssetID) ([]codec.U256, error) {
	r.calls = append(r.calls, append([]codec.AssetID(nil), assets...))
	out := make([]codec.U256, len(assets))
	for i := range out {
		out[i] = r.v
	}
	return out, nil
}

// validEffects returns a ContractEffects blob correctly attributed to s.ContractID: one
// StateDiff entry, one present and one deletion, one event, one outbox message, non-empty
// ReturnData, and claimed at claimed units.
func validEffects(s settlement, claimed uint64) codec.ContractEffects {
	return codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: s.GlobalInputIndex,
		StateDiff: []codec.LocalStateDiffEntry{
			{LocalKey: []byte("k1"), Value: []byte("v1")},
			{LocalKey: []byte("k2"), Value: nil},
		},
		Events: []codec.Event{
			{ContractID: s.ContractID, InputIndex: s.GlobalInputIndex, EventIndex: 0, Data: []byte("event-data")},
		},
		Outbox: []codec.OutboxMessage{
			{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: 0, Target: codec.L2Delivery{TargetContract: testOtherHash}, Payload: []byte("payload")},
		},
		ReturnData:     []byte("return-data"),
		ClaimedDeposit: u256(claimed),
	}
}

func encodeEffects(t *testing.T, eff codec.ContractEffects) []byte {
	t.Helper()
	b, err := eff.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("ContractEffects.Encode: %v", err)
	}
	return b
}

// assertRefundOnlyShape asserts eff carries no contract-declared content: nil StateDiff/Events,
// zero ClaimedDeposit, nil ReturnData, and exactly the refund s.refund(zero, 0) would produce.
func assertRefundOnlyShape(t *testing.T, s settlement, eff domainEffects) {
	t.Helper()
	if eff.StateDiff != nil {
		t.Errorf("StateDiff = %v, want nil", eff.StateDiff)
	}
	if eff.Events != nil {
		t.Errorf("Events = %v, want nil", eff.Events)
	}
	if eff.ReturnData != nil {
		t.Errorf("ReturnData = %v, want nil", eff.ReturnData)
	}
	if eff.ClaimedDeposit != (codec.U256{}) {
		t.Errorf("ClaimedDeposit = %x, want zero", eff.ClaimedDeposit)
	}
	want := s.refund(codec.U256{}, 0)
	if !reflect.DeepEqual(eff.OutboxMessages, want) {
		t.Errorf("OutboxMessages = %+v, want %+v", eff.OutboxMessages, want)
	}
}

// blobMetered is the gas a status past the result-blob charge reports before any later charge:
// the engine's metered gas plus the charge for eff's encoded blob.
func blobMetered(t *testing.T, metered uint64, eff codec.ContractEffects) uint64 {
	t.Helper()
	return metered + module.ResultBlobCost(len(encodeEffects(t, eff)))
}

func TestSettleStatusMap(t *testing.T) {
	s := baseSettlement()
	metered := uint64(100_000)

	// w is one witness charge. validEffects writes k1 and deletes k2, neither accessed by the
	// run, so step 6 charges two, and its net growth makes step 6a charge a third for the
	// quota key.
	w := module.WitnessKeyCost()

	validBlobEff := validEffects(s, 500)
	validCharge := effectCharge(validBlobEff)

	forgedEventEff := validEffects(s, 500)
	forgedEventEff.Events[0].ContractID = testOtherHash

	reservedKeyEff := validEffects(s, 500)
	reservedKeyEff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}}

	oversizedReturnEff := validEffects(s, 500)
	oversizedReturnEff.ReturnData = make([]byte, codec.MaxReturnData+1)
	oversizedReturnCharge := effectCharge(oversizedReturnEff)

	oversizedResultEff := validEffects(s, 500)
	oversizedResultEff.StateDiff = []codec.LocalStateDiffEntry{
		{LocalKey: []byte("big1"), Value: make([]byte, codec.MaxStateValueSize)},
		{LocalKey: []byte("big2"), Value: make([]byte, codec.MaxStateValueSize)},
		{LocalKey: []byte("big3"), Value: make([]byte, codec.MaxStateValueSize)},
	}
	oversizedResultCharge := effectCharge(oversizedResultEff)

	// validEffects nets 66 bytes (one 2-byte value plus the 64-byte leaf overhead), so a quota
	// of 65 purchased bytes is exceeded by one.
	quotaExceededSettlement := s
	quotaExceededSettlement.State = &mapState{values: map[domain.Path][]byte{
		derive(testContractID, keyQuota): encodeQuota(65, 0),
	}}

	unaffordableSettlement := s
	unaffordableSettlement.GasBudget = metered
	unaffordableEff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, ClaimedDeposit: codec.U256{}}

	cases := []struct {
		name          string
		s             settlement
		out           engine.Outcome
		wantStatus    codec.Status
		wantGasUsed   uint64
		wantAbortCode int32
	}{
		{"OutOfGas", s, engine.Outcome{Kind: engine.OutOfGas}, codec.StatusOutOfGas, s.GasBudget, 0},
		{"Trapped", s, engine.Outcome{Kind: engine.Trapped, GasUsed: metered}, codec.StatusRuntimeFault, metered, 0},
		{"Aborted", s, engine.Outcome{Kind: engine.Aborted, GasUsed: metered, AbortCode: 7}, codec.StatusRevert, metered, 7},
		{"ReturnedNegative", s, engine.Outcome{Kind: engine.Returned, Ret: -5, GasUsed: metered}, codec.StatusRevert, metered, 5},
		{"ValidBlob", s, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, validBlobEff)}, codec.StatusSuccess, blobMetered(t, metered, validBlobEff) + validCharge + 3*w, 0},
		{"MalformedBlob", s, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: []byte{0xFF, 0xFF}}, codec.StatusRuntimeFault, metered + module.ResultBlobCost(2), 0},
		{"ForgedEventContractID", s, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, forgedEventEff)}, codec.StatusRuntimeFault, blobMetered(t, metered, forgedEventEff), 0},
		{"ReservedKeyWrite", s, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, reservedKeyEff)}, codec.StatusUnauthorized, blobMetered(t, metered, reservedKeyEff), 0},
		{"UnaffordableEffectCharge", unaffordableSettlement, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, unaffordableEff)}, codec.StatusOutOfGas, unaffordableSettlement.GasBudget, 0},
		{"StorageQuotaExceeded", quotaExceededSettlement, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, validBlobEff)}, codec.StatusStorageQuotaExceeded, blobMetered(t, metered, validBlobEff) + validCharge + 3*w, 0},
		{"ResultTooLargeReturnData", s, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, oversizedReturnEff)}, codec.StatusResultTooLarge, blobMetered(t, metered, oversizedReturnEff) + oversizedReturnCharge + 3*w, 0},
		{"ResultTooLargeExecutionResult", s, engine.Outcome{Kind: engine.Returned, Ret: 0, GasUsed: metered, ResultBlob: encodeEffects(t, oversizedResultEff)}, codec.StatusResultTooLarge, blobMetered(t, metered, oversizedResultEff) + oversizedResultCharge + 4*w, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eff, err := tc.s.settle(tc.out)
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if eff.Status != tc.wantStatus {
				t.Errorf("Status = %v, want %v", eff.Status, tc.wantStatus)
			}
			if eff.GasUsed != tc.wantGasUsed {
				t.Errorf("GasUsed = %d, want %d", eff.GasUsed, tc.wantGasUsed)
			}
			if eff.AbortCode != tc.wantAbortCode {
				t.Errorf("AbortCode = %d, want %d", eff.AbortCode, tc.wantAbortCode)
			}
			if tc.wantStatus == codec.StatusStorageQuotaExceeded {
				assertRefundOnlyShape(t, tc.s, eff)
			}
		})
	}
}

func TestSettleUnknownOutcomeKindHalts(t *testing.T) {
	s := baseSettlement()
	_, err := s.settle(engine.Outcome{Kind: engine.OutcomeKind(99)})
	if err == nil {
		t.Fatal("settle: err = nil, want non-nil error for an unrecognized outcome kind")
	}
}

func TestSettleRevertData(t *testing.T) {
	s := baseSettlement()
	metered := uint64(50_000)

	t.Run("Aborted carries the revert data", func(t *testing.T) {
		data := []byte{0xDE, 0xAD, 0xBE, 0xEF}
		eff, err := s.settle(engine.Outcome{Kind: engine.Aborted, GasUsed: metered, AbortCode: 7, RevertData: data})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if eff.Status != codec.StatusRevert {
			t.Fatalf("Status = %v, want StatusRevert", eff.Status)
		}
		if !bytes.Equal(eff.ReturnData, data) {
			t.Fatalf("ReturnData = %x, want %x", eff.ReturnData, data)
		}
		if eff.AbortCode != 7 {
			t.Fatalf("AbortCode = %d, want 7", eff.AbortCode)
		}
		eff.ReturnData = nil
		assertRefundOnlyShape(t, s, eff)
	})

	for _, tc := range []struct {
		name string
		kind engine.OutcomeKind
	}{
		{"AbortTooLarge", engine.AbortTooLarge},
		{"ResultTooLarge", engine.ResultTooLarge},
	} {
		t.Run(tc.name+" is RESULT_TOO_LARGE", func(t *testing.T) {
			eff, err := s.settle(engine.Outcome{Kind: tc.kind, GasUsed: metered})
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if eff.Status != codec.StatusResultTooLarge {
				t.Fatalf("Status = %v, want StatusResultTooLarge", eff.Status)
			}
			if eff.GasUsed != metered {
				t.Fatalf("GasUsed = %d, want %d", eff.GasUsed, metered)
			}
			if eff.AbortCode != 0 {
				t.Fatalf("AbortCode = %d, want 0", eff.AbortCode)
			}
			assertRefundOnlyShape(t, s, eff)
		})
	}
}

func TestSettleAbortCode(t *testing.T) {
	s := baseSettlement()
	metered := uint64(50_000)

	abortCases := []struct {
		name string
		code int32
	}{
		{"zero", 0},
		{"one", 1},
		{"negativeOne", -1},
		{"maxInt32", math.MaxInt32},
	}
	for _, tc := range abortCases {
		t.Run("Aborted/"+tc.name, func(t *testing.T) {
			out := engine.Outcome{Kind: engine.Aborted, GasUsed: metered, AbortCode: tc.code}
			eff, err := s.settle(out)
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if eff.Status != codec.StatusRevert {
				t.Fatalf("Status = %v, want StatusRevert", eff.Status)
			}
			if eff.AbortCode != tc.code {
				t.Fatalf("AbortCode = %d, want %d", eff.AbortCode, tc.code)
			}
			assertRefundOnlyShape(t, s, eff)
		})
	}

	retCases := []struct {
		name string
		ret  int64
		want int32
	}{
		{"minusOne", -1, 1},
		{"minusTwo", -2, 2},
		{"minus1Shl32", -(int64(1) << 32), 0},
		{"minus1Shl32Plus5", -(int64(1)<<32 + 5), 5},
		{"minInt64", math.MinInt64, 0},
	}
	for _, tc := range retCases {
		t.Run("Returned/"+tc.name, func(t *testing.T) {
			out := engine.Outcome{Kind: engine.Returned, Ret: tc.ret, GasUsed: metered}
			eff, err := s.settle(out)
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if eff.Status != codec.StatusRevert {
				t.Fatalf("Status = %v, want StatusRevert", eff.Status)
			}
			if eff.AbortCode != tc.want {
				t.Fatalf("AbortCode = %d, want %d", eff.AbortCode, tc.want)
			}
			assertRefundOnlyShape(t, s, eff)
		})
	}
}

func TestSettleRootsInBlobRejected(t *testing.T) {
	s := baseSettlement()
	execResult := codec.ExecutionResult{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, ClaimedDeposit: codec.U256{}}
	b, err := execResult.Encode(codec.Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("ExecutionResult.Encode: %v", err)
	}
	eff, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: b})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if eff.Status != codec.StatusRuntimeFault {
		t.Fatalf("Status = %v, want StatusRuntimeFault", eff.Status)
	}
}

func TestSettleTruncatedBlobRejected(t *testing.T) {
	s := baseSettlement()
	b := encodeEffects(t, validEffects(s, 500))
	truncated := b[:len(b)-32] // drop claimed_deposit

	eff, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: truncated})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if eff.Status != codec.StatusRuntimeFault {
		t.Fatalf("Status = %v, want StatusRuntimeFault", eff.Status)
	}
}

// An over-long blob is rejected on its length, ahead of every check on its contents: the blob
// below is also malformed, and still carries RESULT_TOO_LARGE rather than RUNTIME_FAULT.
func TestSettleOverLongBlobRejectedBeforeDecode(t *testing.T) {
	s := baseSettlement()
	blob := make([]byte, MaxResultBlob+1)

	eff, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: blob})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if eff.Status != codec.StatusResultTooLarge {
		t.Fatalf("Status = %v, want StatusResultTooLarge", eff.Status)
	}
	if eff.GasUsed != 1000 {
		t.Fatalf("GasUsed = %d, want the metered gas 1000", eff.GasUsed)
	}
}

// A well-formed blob at the bound still decodes, so the check is a ceiling and not an
// off-by-one that rejects the largest admissible blob.
func TestSettleBlobAtBoundAccepted(t *testing.T) {
	s := baseSettlement()
	b := encodeEffects(t, validEffects(s, 500))
	if len(b) > MaxResultBlob {
		t.Fatalf("fixture blob is %d bytes, above MaxResultBlob %d", len(b), MaxResultBlob)
	}

	eff, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: b})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if eff.Status == codec.StatusResultTooLarge {
		t.Fatal("a blob within the bound was rejected on length")
	}
}

func TestSettleGlobalInputIndexMismatch(t *testing.T) {
	s := baseSettlement()
	// No events/outbox, so the blob's own internal InputIndex-consistency check (unrelated to
	// step 2) has nothing to enforce; only c.GlobalInputIndex itself disagrees with s's.
	eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex + 1, ClaimedDeposit: codec.U256{}}

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusRuntimeFault {
		t.Fatalf("Status = %v, want StatusRuntimeFault", got.Status)
	}
}

func TestSettleAttribution(t *testing.T) {
	s := baseSettlement()
	metered := uint64(1000)

	t.Run("EventForged", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.Events[0].ContractID = testOtherHash
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
		assertRefundOnlyShape(t, s, got)
	})

	t.Run("OutboxForged", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.Outbox[0].SourceContract = testOtherHash
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
		assertRefundOnlyShape(t, s, got)
	})

	t.Run("OutboxForgedZero", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.Outbox[0].SourceContract = types.Hash{} // the refund sentinel
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
		assertRefundOnlyShape(t, s, got)
	})

	t.Run("OutboxForgedZeroContractIDAlsoZero", func(t *testing.T) {
		zeroContract := s
		zeroContract.ContractID = types.Hash{}
		eff := validEffects(zeroContract, 500)
		eff.Outbox[0].SourceContract = types.Hash{} // the refund sentinel
		got, err := zeroContract.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
	})

	t.Run("SecondEventForged", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.Events = []codec.Event{
			{ContractID: s.ContractID, InputIndex: s.GlobalInputIndex, EventIndex: 0, Data: []byte("ok")},
			{ContractID: testOtherHash, InputIndex: s.GlobalInputIndex, EventIndex: 1, Data: []byte("forged")},
		}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
	})

	t.Run("PrecedesReservedKeyCheck", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.Events[0].ContractID = testOtherHash
		eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %v, want StatusRuntimeFault (2a precedes step 3)", got.Status)
		}
	})
}

func TestSettleDuplicateDerivedKeys(t *testing.T) {
	s := baseSettlement()
	eff := validEffects(s, 500)
	eff.StateDiff = []codec.LocalStateDiffEntry{
		{LocalKey: []byte("dup"), Value: []byte("a")},
		{LocalKey: []byte("dup"), Value: []byte("b")},
	}
	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusRuntimeFault {
		t.Fatalf("Status = %v, want StatusRuntimeFault", got.Status)
	}
}

func TestSettleClaimBounds(t *testing.T) {
	t.Run("ClaimedExceedsDepositAmount", func(t *testing.T) {
		s := baseSettlement()
		eff := validEffects(s, 1001) // depositAmount = 1000
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %v, want StatusRuntimeFault", got.Status)
		}
	})

	t.Run("ClaimedNonZeroWithZeroDeposit", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAmount = codec.U256{}
		eff := validEffects(s, 1)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %v, want StatusRuntimeFault", got.Status)
		}
	})
}

func TestSettleReservedKeyWrite(t *testing.T) {
	s := baseSettlement()
	for _, k := range reservedKeys {
		t.Run(string(k), func(t *testing.T) {
			eff := validEffects(s, 500)
			eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: append([]byte(nil), k...), Value: []byte{1}}}
			got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if got.Status != codec.StatusUnauthorized {
				t.Fatalf("Status = %v, want StatusUnauthorized", got.Status)
			}
		})
	}
}

func TestSettleStep3PositionalPrecedence(t *testing.T) {
	s := baseSettlement()

	t.Run("ReservedThenDuplicate", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.StateDiff = []codec.LocalStateDiffEntry{
			{LocalKey: append([]byte(nil), keyCodeHash...), Value: []byte{1}},
			{LocalKey: []byte("k"), Value: []byte("a")},
			{LocalKey: []byte("k"), Value: []byte("b")},
		}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusUnauthorized {
			t.Fatalf("Status = %v, want StatusUnauthorized (reserved entry reached first)", got.Status)
		}
	})

	t.Run("DuplicateThenReserved", func(t *testing.T) {
		eff := validEffects(s, 500)
		eff.StateDiff = []codec.LocalStateDiffEntry{
			{LocalKey: []byte("k"), Value: []byte("a")},
			{LocalKey: []byte("k"), Value: []byte("b")},
			{LocalKey: append([]byte(nil), keyCodeHash...), Value: []byte{1}},
		}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %v, want StatusRuntimeFault (duplicate key reached first)", got.Status)
		}
	})
}

// TestSettleOutboxAtCapacityAppendsRefund freezes the outbox exemption:
// a contract at MaxOutboxPerExecution messages with a non-zero
// remainder still gets its refund, in the ExecutionResult's 33rd slot.
func TestSettleOutboxAtCapacityAppendsRefund(t *testing.T) {
	s := baseSettlement()
	eff := validEffects(s, 500)
	outbox := make([]codec.OutboxMessage, codec.MaxOutboxPerExecution)
	for i := range outbox {
		outbox[i] = codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(i), Target: codec.L2Delivery{TargetContract: testOtherHash}}
	}
	eff.Outbox = outbox

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want StatusSuccess", got.Status)
	}
	if len(got.OutboxMessages) != codec.MaxOutboxPerResult {
		t.Fatalf("len(OutboxMessages) = %d, want %d", len(got.OutboxMessages), codec.MaxOutboxPerResult)
	}
	refund := got.OutboxMessages[len(got.OutboxMessages)-1]
	if refund.SourceContract != (types.Hash{}) {
		t.Fatalf("refund SourceContract = %x, want zero", refund.SourceContract)
	}
	if refund.OutboxIndex != codec.MaxOutboxPerExecution {
		t.Fatalf("refund OutboxIndex = %d, want %d", refund.OutboxIndex, codec.MaxOutboxPerExecution)
	}
}

// TestSettleOutboxNoPadOnZeroRemainder freezes the no-pad case: a contract at exactly
// MaxOutboxPerExecution messages with a zero remainder emits no refund, so the
// ExecutionResult carries MaxOutboxPerExecution messages, not MaxOutboxPerResult.
func TestSettleOutboxNoPadOnZeroRemainder(t *testing.T) {
	s := baseSettlement()
	eff := validEffects(s, 1000) // claims the whole deposit: zero remainder
	outbox := make([]codec.OutboxMessage, codec.MaxOutboxPerExecution)
	for i := range outbox {
		outbox[i] = codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(i), Target: codec.L2Delivery{TargetContract: testOtherHash}}
	}
	eff.Outbox = outbox

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want StatusSuccess", got.Status)
	}
	if len(got.OutboxMessages) != codec.MaxOutboxPerExecution {
		t.Fatalf("len(OutboxMessages) = %d, want %d (no pad)", len(got.OutboxMessages), codec.MaxOutboxPerExecution)
	}
}

// TestSettleReceiptAbortCode freezes that the abort code reaches the receipt through refDerive,
// the only codec.Receipt assembler in the tree: AbortCode = 7 for abort(7) and 0 for a
// RUNTIME_FAULT.
func TestSettleReceiptAbortCode(t *testing.T) {
	s := baseSettlement()

	newAccessor := func(t *testing.T) *state.Accessor {
		t.Helper()
		store := state.OpenEmpty()
		t.Cleanup(func() { store.Close() })
		return store.Accessor()
	}

	t.Run("Abort", func(t *testing.T) {
		eff, err := s.settle(engine.Outcome{Kind: engine.Aborted, GasUsed: 1000, AbortCode: 7})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		acc := newAccessor(t)
		ref := refDerive(t, eff, acc, s.GlobalInputIndex, 1, types.Hash{}, types.Hash{}, types.Hash{})
		if ref.Receipt.AbortCode != 7 {
			t.Fatalf("Receipt.AbortCode = %d, want 7", ref.Receipt.AbortCode)
		}
	})

	t.Run("RuntimeFault", func(t *testing.T) {
		eff, err := s.settle(engine.Outcome{Kind: engine.Trapped, GasUsed: 1000})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		acc := newAccessor(t)
		ref := refDerive(t, eff, acc, s.GlobalInputIndex, 1, types.Hash{}, types.Hash{}, types.Hash{})
		if ref.Receipt.AbortCode != 0 {
			t.Fatalf("Receipt.AbortCode = %d, want 0", ref.Receipt.AbortCode)
		}
	})
}

func TestSettleRefundIndex(t *testing.T) {
	t.Run("SuccessWithNContractMessages", func(t *testing.T) {
		s := baseSettlement()
		eff := validEffects(s, 500) // one contract message, remainder 500
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", got.Status)
		}
		if len(got.OutboxMessages) != 2 {
			t.Fatalf("len(OutboxMessages) = %d, want 2", len(got.OutboxMessages))
		}
		refund := got.OutboxMessages[1]
		if refund.OutboxIndex != 1 {
			t.Fatalf("refund OutboxIndex = %d, want 1", refund.OutboxIndex)
		}
	})

	t.Run("FailureRefundAtZero", func(t *testing.T) {
		s := baseSettlement()
		eff := validEffects(s, 500)
		eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}} // forces UNAUTHORIZED
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if len(got.OutboxMessages) != 1 || got.OutboxMessages[0].OutboxIndex != 0 {
			t.Fatalf("OutboxMessages = %+v, want single refund at index 0", got.OutboxMessages)
		}
	})

	t.Run("ZeroRemainderNoRefundSuccess", func(t *testing.T) {
		s := baseSettlement()
		eff := validEffects(s, 1000) // claims the whole deposit
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if len(got.OutboxMessages) != 1 {
			t.Fatalf("len(OutboxMessages) = %d, want 1 (contract message only, no refund)", len(got.OutboxMessages))
		}
	})

	t.Run("ZeroRemainderNoRefundFailure", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAmount = codec.U256{}
		eff := validEffects(s, 0)
		eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if len(got.OutboxMessages) != 0 {
			t.Fatalf("OutboxMessages = %+v, want none", got.OutboxMessages)
		}
	})
}

func TestSettleResultTooLargeBecauseOfRefund(t *testing.T) {
	s := baseSettlement()
	eff := validEffects(s, 500) // non-zero remainder forces a refund message
	eff.Outbox = nil
	eff.Events = nil

	// Size two StateDiff entries, each within codec.MaxStateValueSize, so the contract-only
	// ExecutionResult and the 52-byte quota entry fit under MaxExecutionResult but the
	// ~133-byte refund pushes it over.
	eff.StateDiff = []codec.LocalStateDiffEntry{
		{LocalKey: []byte("k1"), Value: make([]byte, codec.MaxStateValueSize)},
		{LocalKey: []byte("k2"), Value: make([]byte, codec.MaxStateValueSize-267)},
	}
	eff.ReturnData = nil

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusResultTooLarge {
		t.Fatalf("Status = %v, want StatusResultTooLarge", got.Status)
	}
	want := s.refund(codec.U256{}, 0)
	if !reflect.DeepEqual(got.OutboxMessages, want) {
		t.Fatalf("OutboxMessages = %+v, want %+v (refund-only)", got.OutboxMessages, want)
	}
}

func TestSettleFailureShapeDiscardsContent(t *testing.T) {
	s := baseSettlement()
	eff := validEffects(s, 500)
	eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}}

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusUnauthorized {
		t.Fatalf("Status = %v, want StatusUnauthorized", got.Status)
	}
	assertRefundOnlyShape(t, s, got)
}

func TestSettleSuccessStateDiffSortedAndDeletionsPreserved(t *testing.T) {
	s := baseSettlement()
	eff := validEffects(s, 500)
	// Blob order deliberately not ascending by derived key; derive() is a hash so the sorted
	// order is unpredictable a priori -- assert the result equals a fresh sort of what was
	// derived, and that the deletion (nil Value) entry survives as nil.
	eff.StateDiff = []codec.LocalStateDiffEntry{
		{LocalKey: []byte("zzz"), Value: []byte("present")},
		{LocalKey: []byte("aaa"), Value: nil}, // deletion
	}

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
	if err != nil {
		t.Fatalf("settle: %v", err)
	}
	if got.Status != codec.StatusSuccess {
		t.Fatalf("Status = %v, want StatusSuccess", got.Status)
	}
	// The two contract entries plus the runtime's quota and custody entries.
	if len(got.StateDiff) != 4 {
		t.Fatalf("len(StateDiff) = %d, want 4", len(got.StateDiff))
	}
	for i := 1; i < len(got.StateDiff); i++ {
		if string(got.StateDiff[i-1].Path[:]) > string(got.StateDiff[i].Path[:]) {
			t.Fatalf("StateDiff not sorted ascending by derived key: %v", got.StateDiff)
		}
	}
	var foundDeletion bool
	for _, e := range got.StateDiff {
		if e.Path == derive(s.ContractID, []byte("aaa")) {
			foundDeletion = true
			if e.Value != nil {
				t.Fatalf("deletion entry Value = %v, want nil", e.Value)
			}
		}
	}
	if !foundDeletion {
		t.Fatal("deletion entry not found in StateDiff")
	}
}

// custodyLeaf is the 32-byte custody-balance leaf holding v.
func custodyLeaf(t *testing.T, v *big.Int) []byte {
	t.Helper()
	u := u256FromBig(t, v)
	return u[:]
}

// seedBalance puts a custody-balance leaf of v for asset into s's state, which must be a
// *mapState.
func seedBalance(t *testing.T, s settlement, asset codec.AssetID, v *big.Int) {
	t.Helper()
	s.State.(*mapState).values[custodyPath(s.ContractID, asset)] = custodyLeaf(t, v)
}

// seedCovering seeds s's custody balances so every debit of eff's contract withdrawals and
// burns passes step 4a, as coverBalances does for a vector.
func seedCovering(t *testing.T, s settlement, eff codec.ContractEffects) {
	t.Helper()
	for asset, balance := range coverBalances(t, encodeEffects(t, eff), s.DepositAsset) {
		if balance.Sign() > 0 {
			seedBalance(t, s, asset, balance)
		}
	}
}

// domainEffects is a local alias so this file's helper signatures stay short.
type domainEffects = domain.Effects

// twoPow255 is the cap baseSettlement's lookup answers for every asset.
func twoPow255() *big.Int { return new(big.Int).Lsh(big.NewInt(1), 255) }

// u256FromBig converts v into a codec.U256, failing the test on overflow.
func u256FromBig(t *testing.T, v *big.Int) codec.U256 {
	t.Helper()
	out, err := codec.U256FromBig(v)
	if err != nil {
		t.Fatalf("codec.U256FromBig: %v", err)
	}
	return out
}

// withdrawalAsset returns a distinct AssetID for byte b, distinct from the zero AssetID
// baseSettlement's deposit uses.
func withdrawalAsset(b byte) codec.AssetID {
	var a codec.AssetID
	a[31] = b
	return a
}

// TestSettleStep5aCaps covers how step 5a reads the per-asset cap from
// the input's Caps lookup: per-asset totals, an asset with no
// AssetConfig (cap 0), the ascending lookup order, a lookup error and a
// missing lookup.
func TestSettleStep5aCaps(t *testing.T) {
	const metered = uint64(1000)
	assetA, assetB, assetC := withdrawalAsset(1), withdrawalAsset(2), withdrawalAsset(3)
	assetD, assetE, assetF := withdrawalAsset(4), withdrawalAsset(5), withdrawalAsset(6)

	type withdrawal struct {
		asset  codec.AssetID
		amount uint64
	}
	var lastEff codec.ContractEffects
	settle := func(t *testing.T, s settlement, ws ...withdrawal) (domain.Effects, error) {
		t.Helper()
		eff := validEffects(s, 0)
		eff.Outbox = nil
		for i, w := range ws {
			eff.Outbox = append(eff.Outbox, codec.OutboxMessage{
				SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(i),
				Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: w.asset, Amount: u256(w.amount)},
			})
		}
		lastEff = eff
		seedCovering(t, s, eff)
		return s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
	}
	table := func(m capTable) capFunc {
		return func(a codec.AssetID) (codec.U256, error) { return m[a], nil }
	}

	t.Run("PerAssetCaps", func(t *testing.T) {
		s := baseSettlement()
		s.Caps = table(capTable{assetA: u256(10), assetB: u256(5)})
		got, err := settle(t, s, withdrawal{assetA, 4}, withdrawal{assetA, 4}, withdrawal{assetB, 5})
		if err != nil || got.Status != codec.StatusSuccess {
			t.Fatalf("settle = %v, %v; want StatusSuccess", got.Status, err)
		}
	})

	t.Run("SummedAboveCap", func(t *testing.T) {
		s := baseSettlement()
		s.Caps = table(capTable{assetA: u256(10)})
		got, err := settle(t, s, withdrawal{assetA, 6}, withdrawal{assetA, 5})
		if err != nil || got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, lastEff) {
			t.Fatalf("settle = %v, gas %d, %v; want RUNTIME_FAULT at %d", got.Status, got.GasUsed, err, blobMetered(t, metered, lastEff))
		}
		if want := s.refund(codec.U256{}, 0); !reflect.DeepEqual(got.OutboxMessages, want) {
			t.Fatalf("OutboxMessages = %+v, want the refund %+v", got.OutboxMessages, want)
		}
	})

	t.Run("UnconfiguredNonZero", func(t *testing.T) {
		s := baseSettlement()
		s.Caps = table(capTable{assetA: u256(10)})
		got, err := settle(t, s, withdrawal{assetC, 1})
		if err != nil || got.Status != codec.StatusRuntimeFault {
			t.Fatalf("settle = %v, %v; want RUNTIME_FAULT", got.Status, err)
		}
	})

	t.Run("OneAscendingLookup", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAsset = assetF
		rec := &capRecorder{v: u256(100)}
		s.Caps = rec
		got, err := settle(t, s, withdrawal{assetE, 1}, withdrawal{assetB, 1}, withdrawal{assetD, 1}, withdrawal{assetA, 1}, withdrawal{assetC, 1})
		if err != nil || got.Status != codec.StatusSuccess {
			t.Fatalf("settle = %v, %v; want StatusSuccess", got.Status, err)
		}
		if want := [][]codec.AssetID{{assetA, assetB, assetC, assetD, assetE}}; !reflect.DeepEqual(rec.calls, want) {
			t.Fatalf("lookups = %x, want %x (one call, ascending, the deposit asset never looked up)", rec.calls, want)
		}
	})

	t.Run("LookupError", func(t *testing.T) {
		s := baseSettlement()
		errCap := errors.New("cap source down")
		s.Caps = capFunc(func(codec.AssetID) (codec.U256, error) { return codec.U256{}, errCap })
		if _, err := settle(t, s, withdrawal{assetA, 1}); !errors.Is(err, errCap) {
			t.Fatalf("settle err = %v, want errCap", err)
		}
	})

	t.Run("NilCaps", func(t *testing.T) {
		s := baseSettlement()
		s.Caps = nil
		if _, err := settle(t, s, withdrawal{assetA, 1}); err == nil {
			t.Fatalf("settle with a withdrawal and no lookup: err = nil, want an error")
		}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, validEffects(s, 0))})
		if err != nil || got.Status != codec.StatusSuccess {
			t.Fatalf("settle without a withdrawal = %v, %v; want StatusSuccess", got.Status, err)
		}
	})
}

// TestSettleStep5aRejects covers the four ways the per-asset withdrawal
// cap rejects an input with RUNTIME_FAULT at the metered gas, before
// the effect charge runs.
func TestSettleStep5aRejects(t *testing.T) {
	cap := twoPow255()
	metered := uint64(1000)

	assertRejected := func(t *testing.T, s settlement, eff codec.ContractEffects) {
		t.Helper()
		seedCovering(t, s, eff)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
	}

	t.Run("SingleAssetOverCap", func(t *testing.T) {
		s := baseSettlement()
		over := new(big.Int).Add(cap, big.NewInt(1))
		eff := codec.ContractEffects{
			Version:          codec.ExecutionResultVersion,
			GlobalInputIndex: s.GlobalInputIndex,
			Outbox: []codec.OutboxMessage{
				{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: withdrawalAsset(1), Amount: u256FromBig(t, over)}},
			},
			ClaimedDeposit: codec.U256{},
		}
		assertRejected(t, s, eff)
	})

	t.Run("TooManyAssets", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAmount = codec.U256{} // isolate the footprint check to the withdrawal messages alone
		outbox := make([]codec.OutboxMessage, codec.MaxAssetsPerBatch+1)
		for i := range outbox {
			outbox[i] = codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(i), Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: withdrawalAsset(byte(i + 1)), Amount: u256(1)}}
		}
		eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, Outbox: outbox, ClaimedDeposit: codec.U256{}}
		assertRejected(t, s, eff)
	})

	t.Run("SixteenAssetsPlusDepositSeventeenth", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAsset = withdrawalAsset(200) // distinct from every withdrawal asset below
		outbox := make([]codec.OutboxMessage, codec.MaxAssetsPerBatch)
		for i := range outbox {
			outbox[i] = codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(i), Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: withdrawalAsset(byte(i + 1)), Amount: u256(1)}}
		}
		eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, Outbox: outbox, ClaimedDeposit: codec.U256{}}
		assertRejected(t, s, eff)
	})

}

// TestSettleStep5aAdmits covers the ways the cap does not reject: a withdrawal at exactly the
// cap in an asset distinct from the deposit's, a withdrawal at the cap sharing the deposit's
// asset, a deposit alone above the cap (the deposit amount is never counted), and a failed
// input's refund, which never reaches step 5a at all.
func TestSettleStep5aAdmits(t *testing.T) {
	t.Run("WithdrawalAtCapDifferentAsset", func(t *testing.T) {
		s := baseSettlement() // DepositAsset is the zero AssetID, DepositAmount 1000
		eff := validEffects(s, 0)
		eff.Outbox = []codec.OutboxMessage{
			{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: withdrawalAsset(1), Amount: u256FromBig(t, twoPow255())}},
		}
		seedCovering(t, s, eff)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", got.Status)
		}
	})

	t.Run("WithdrawalAtCapSameAssetAsDeposit", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAsset = withdrawalAsset(1)
		s.DepositAmount = u256FromBig(t, new(big.Int).Sub(twoPow255(), big.NewInt(1)))
		eff := validEffects(s, 0)
		eff.Outbox = []codec.OutboxMessage{
			{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: 0, Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: withdrawalAsset(1), Amount: u256FromBig(t, twoPow255())}},
		}
		seedCovering(t, s, eff)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", got.Status)
		}
	})

	t.Run("DepositAloneOverCap", func(t *testing.T) {
		s := baseSettlement()
		over := new(big.Int).Add(twoPow255(), big.NewInt(1))
		s.DepositAmount = u256FromBig(t, over)
		eff := validEffects(s, 0)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess (step 5a never counts the deposit amount)", got.Status)
		}
	})

	t.Run("RefundAboveCapOnFailedInputUntouched", func(t *testing.T) {
		s := baseSettlement()
		over := new(big.Int).Add(twoPow255(), big.NewInt(1))
		s.DepositAmount = u256FromBig(t, over)
		eff := validEffects(s, 0)
		eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}} // forces UNAUTHORIZED, well before step 5a
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		if got.Status != codec.StatusUnauthorized {
			t.Fatalf("Status = %v, want StatusUnauthorized", got.Status)
		}
		want := s.refund(codec.U256{}, 0)
		if !reflect.DeepEqual(got.OutboxMessages, want) {
			t.Fatalf("OutboxMessages = %+v, want %+v (refund untouched by step 5a)", got.OutboxMessages, want)
		}
	})
}

// chargeFixture is a settlement over a recording state plus a ContractEffects carrying only the
// given StateDiff, so each charge point is exercised alone.
func chargeFixture(diff []codec.LocalStateDiffEntry, existing map[domain.Path][]byte, purchased uint64) (settlement, *mapState, codec.ContractEffects) {
	s := baseSettlement()
	values := map[domain.Path][]byte{derive(testContractID, keyQuota): encodeQuota(purchased, 0)}
	for p, v := range existing {
		values[p] = v
	}
	st := &mapState{values: values}
	s.State = st
	return s, st, codec.ContractEffects{
		Version:          codec.ExecutionResultVersion,
		GlobalInputIndex: s.GlobalInputIndex,
		StateDiff:        diff,
	}
}

func quotaWasRead(st *mapState) bool {
	for _, p := range st.reads {
		if p == derive(testContractID, keyQuota) {
			return true
		}
	}
	return false
}

func TestSettleResultBlobCharge(t *testing.T) {
	const metered = 1000
	s, _, eff := chargeFixture(nil, nil, 1<<20)
	blob := encodeEffects(t, eff)
	blobCharge := module.ResultBlobCost(len(blob))
	full := metered + blobCharge + effectCharge(eff)

	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob})
	if err != nil || got.Status != codec.StatusSuccess || got.GasUsed != full {
		t.Fatalf("settle = %v, gas %d, %v; want SUCCESS at %d", got.Status, got.GasUsed, err, full)
	}

	short := s
	short.GasBudget = metered + blobCharge - 1
	got, err = short.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob})
	if err != nil || got.Status != codec.StatusOutOfGas || got.GasUsed != short.GasBudget {
		t.Fatalf("one short: settle = %v, gas %d, %v; want OUT_OF_GAS at %d", got.Status, got.GasUsed, err, short.GasBudget)
	}

	// A malformed blob still pays for its length before it is decoded.
	got, err = s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: []byte{0xFF}})
	if err != nil || got.Status != codec.StatusRuntimeFault || got.GasUsed != metered+module.ResultBlobCost(1) {
		t.Fatalf("malformed: settle = %v, gas %d, %v; want RUNTIME_FAULT at %d", got.Status, got.GasUsed, err, metered+module.ResultBlobCost(1))
	}

	got, err = s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: make([]byte, MaxResultBlob+1)})
	if err != nil || got.Status != codec.StatusResultTooLarge || got.GasUsed != metered {
		t.Fatalf("over-long: settle = %v, gas %d, %v; want RESULT_TOO_LARGE at %d with no blob charge", got.Status, got.GasUsed, err, metered)
	}
}

func TestSettleWitnessCharge(t *testing.T) {
	const metered = 1000
	w := module.WitnessKeyCost()
	pathA := derive(testContractID, []byte("a"))
	diff := []codec.LocalStateDiffEntry{
		{LocalKey: []byte("a"), Value: []byte("12")},
		{LocalKey: []byte("c"), Value: []byte("34")},
	}
	s, _, eff := chargeFixture(diff, map[domain.Path][]byte{pathA: []byte("ab")}, 1<<20)
	blob := encodeEffects(t, eff)
	witnessed := map[domain.Path]struct{}{pathA: {}}
	base := metered + module.ResultBlobCost(len(blob)) + effectCharge(eff)

	// "c" was never accessed: one step 6 charge. Its creation grows state: one step 6a charge.
	got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
	if err != nil || got.Status != codec.StatusSuccess || got.GasUsed != base+2*w {
		t.Fatalf("settle = %v, gas %d, %v; want SUCCESS at %d", got.Status, got.GasUsed, err, base+2*w)
	}

	short := s
	short.GasBudget = base + w - 1
	got, err = short.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
	if err != nil || got.Status != codec.StatusOutOfGas || got.GasUsed != short.GasBudget {
		t.Fatalf("one short of step 6: settle = %v, gas %d, %v; want OUT_OF_GAS at %d", got.Status, got.GasUsed, err, short.GasBudget)
	}

	// A nil Witnessed charges every StateDiff entry.
	got, err = s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob})
	if err != nil || got.Status != codec.StatusSuccess || got.GasUsed != base+3*w {
		t.Fatalf("nil Witnessed: settle = %v, gas %d, %v; want SUCCESS at %d", got.Status, got.GasUsed, err, base+3*w)
	}
}

func TestSettleQuotaWitnessCharge(t *testing.T) {
	const metered = 1000
	w := module.WitnessKeyCost()
	pathA := derive(testContractID, []byte("a"))
	pathC := derive(testContractID, []byte("c"))
	witnessed := map[domain.Path]struct{}{pathA: {}, pathC: {}}
	existing := map[domain.Path][]byte{pathA: []byte("ab")}

	t.Run("ZeroGrowthReadsNoQuota", func(t *testing.T) {
		s, st, eff := chargeFixture([]codec.LocalStateDiffEntry{{LocalKey: []byte("a"), Value: []byte("12")}}, existing, 1<<20)
		blob := encodeEffects(t, eff)
		want := metered + module.ResultBlobCost(len(blob)) + effectCharge(eff)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
		if err != nil || got.Status != codec.StatusSuccess || got.GasUsed != want {
			t.Fatalf("settle = %v, gas %d, %v; want SUCCESS at %d", got.Status, got.GasUsed, err, want)
		}
		if quotaWasRead(st) {
			t.Fatal("quota key was read for a zero-growth diff")
		}
	})

	growing := []codec.LocalStateDiffEntry{{LocalKey: []byte("c"), Value: []byte("34")}}

	t.Run("GrowthChargesOnce", func(t *testing.T) {
		s, st, eff := chargeFixture(growing, existing, 1<<20)
		blob := encodeEffects(t, eff)
		want := metered + module.ResultBlobCost(len(blob)) + effectCharge(eff) + w
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
		if err != nil || got.Status != codec.StatusSuccess || got.GasUsed != want {
			t.Fatalf("settle = %v, gas %d, %v; want SUCCESS at %d", got.Status, got.GasUsed, err, want)
		}
		if !quotaWasRead(st) {
			t.Fatal("quota key was not read for a growing diff")
		}
	})

	t.Run("OneShortIsOutOfGasAndNeverReadsQuota", func(t *testing.T) {
		// purchased 0: the growth would also exceed the quota, but the unpaid read never happens.
		s, st, eff := chargeFixture(growing, existing, 0)
		blob := encodeEffects(t, eff)
		s.GasBudget = metered + module.ResultBlobCost(len(blob)) + effectCharge(eff) + w - 1
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
		if err != nil || got.Status != codec.StatusOutOfGas || got.GasUsed != s.GasBudget {
			t.Fatalf("settle = %v, gas %d, %v; want OUT_OF_GAS at %d", got.Status, got.GasUsed, err, s.GasBudget)
		}
		if quotaWasRead(st) {
			t.Fatal("quota key was read although its witness charge was unaffordable")
		}
	})

	t.Run("QuotaExceededIncludesCharge", func(t *testing.T) {
		s, _, eff := chargeFixture(growing, existing, 0)
		blob := encodeEffects(t, eff)
		want := metered + module.ResultBlobCost(len(blob)) + effectCharge(eff) + w
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
		if err != nil || got.Status != codec.StatusStorageQuotaExceeded || got.GasUsed != want {
			t.Fatalf("settle = %v, gas %d, %v; want STORAGE_QUOTA_EXCEEDED at %d", got.Status, got.GasUsed, err, want)
		}
	})

	t.Run("ResultTooLargeAtStep7IncludesCharge", func(t *testing.T) {
		s, _, eff := chargeFixture(growing, existing, 1<<20)
		eff.ReturnData = make([]byte, codec.MaxReturnData+1)
		blob := encodeEffects(t, eff)
		want := metered + module.ResultBlobCost(len(blob)) + effectCharge(eff) + w
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: blob, Witnessed: witnessed})
		if err != nil || got.Status != codec.StatusResultTooLarge || got.GasUsed != want {
			t.Fatalf("settle = %v, gas %d, %v; want RESULT_TOO_LARGE at %d", got.Status, got.GasUsed, err, want)
		}
	})
}

// TestSettleReadsRuntimeConfig proves settle takes its bounds from the settlement's
// RuntimeConfig: a lowered bound rejects content the Phase 1 bound admits, and a raised bound
// admits content the Phase 1 bound rejects.
func TestSettleReadsRuntimeConfig(t *testing.T) {
	phase1 := codec.Phase1RuntimeConfig()
	with := func(edit func(*codec.RuntimeConfig)) codec.RuntimeConfig {
		cfg := phase1
		edit(&cfg)
		return cfg
	}

	lowered := []struct {
		name string
		cfg  codec.RuntimeConfig
		want codec.Status
	}{
		{"unchanged", phase1, codec.StatusSuccess},
		{"max_events_per_execution 0", with(func(c *codec.RuntimeConfig) { c.MaxEventsPerExecution = 0 }), codec.StatusRuntimeFault},
		{"max_return_data below the return data", with(func(c *codec.RuntimeConfig) { c.MaxReturnData = uint32(len("return-data")) - 1 }), codec.StatusResultTooLarge},
		{"max_execution_result 1", with(func(c *codec.RuntimeConfig) { c.MaxExecutionResult = 1 }), codec.StatusResultTooLarge},
	}
	for _, row := range lowered {
		t.Run("lowered/"+row.name, func(t *testing.T) {
			s := baseSettlement()
			s.GasBudget = 100_000_000
			s.RuntimeConfig = row.cfg
			blob, err := validEffects(s, 500).Encode(phase1)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: blob})
			if err != nil || got.Status != row.want {
				t.Fatalf("settle = %v, %v; want %v", got.Status, err, row.want)
			}
		})
	}

	raised := []struct {
		name  string
		edit  func(*codec.RuntimeConfig)
		shape func(s settlement, eff *codec.ContractEffects)
	}{
		{"max_outbox_per_execution 33",
			func(c *codec.RuntimeConfig) { c.MaxOutboxPerExecution = 33 },
			func(s settlement, eff *codec.ContractEffects) {
				eff.Outbox = nil
				for i := uint32(0); i < 33; i++ {
					eff.Outbox = append(eff.Outbox, codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: i, Target: codec.L2Delivery{TargetContract: testOtherHash}, Payload: []byte("payload")})
				}
			}},
		{"max_events_per_execution 65",
			func(c *codec.RuntimeConfig) { c.MaxEventsPerExecution = 65 },
			func(s settlement, eff *codec.ContractEffects) {
				eff.Events = nil
				for i := uint32(0); i < 65; i++ {
					eff.Events = append(eff.Events, codec.Event{ContractID: s.ContractID, InputIndex: s.GlobalInputIndex, EventIndex: i, Data: []byte("event-data")})
				}
			}},
		{"max_topics_per_event 5",
			func(c *codec.RuntimeConfig) { c.MaxTopicsPerEvent = 5 },
			func(s settlement, eff *codec.ContractEffects) {
				eff.Events[0].Topics = []types.Hash{{1}, {2}, {3}, {4}, {5}}
			}},
		{"max_event_data_size 1025",
			func(c *codec.RuntimeConfig) { c.MaxEventDataSize = 1025 },
			func(s settlement, eff *codec.ContractEffects) { eff.Events[0].Data = make([]byte, 1025) }},
		{"max_state_value_size 16385",
			func(c *codec.RuntimeConfig) { c.MaxStateValueSize = 16385 },
			func(s settlement, eff *codec.ContractEffects) { eff.StateDiff[0].Value = make([]byte, 16385) }},
		{"max_return_data 4097",
			func(c *codec.RuntimeConfig) { c.MaxReturnData = 4097 },
			func(s settlement, eff *codec.ContractEffects) { eff.ReturnData = make([]byte, 4097) }},
		{"max_execution_result 64 KiB",
			func(c *codec.RuntimeConfig) { c.MaxExecutionResult = 64 << 10 },
			func(s settlement, eff *codec.ContractEffects) {
				eff.StateDiff = []codec.LocalStateDiffEntry{
					{LocalKey: []byte("k1"), Value: make([]byte, 16384)},
					{LocalKey: []byte("k3"), Value: make([]byte, 16384)},
				}
			}},
	}
	for _, row := range raised {
		t.Run("raised/"+row.name, func(t *testing.T) {
			s := baseSettlement()
			s.GasBudget = 100_000_000
			cfg := phase1
			row.edit(&cfg)
			s.RuntimeConfig = cfg
			eff := validEffects(s, 500)
			row.shape(s, &eff)
			blob, err := eff.Encode(cfg)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: blob})
			if err != nil || got.Status != codec.StatusSuccess {
				t.Fatalf("settle = %v, %v; want SUCCESS", got.Status, err)
			}
		})
	}
}

// A bound lowered below the content of a blob that encodes under the Phase 1
// config faults step 1's decode.
func TestSettleFaultsOnContentAboveLoweredBound(t *testing.T) {
	rows := []struct {
		name  string
		edit  func(*codec.RuntimeConfig)
		shape func(eff *codec.ContractEffects)
	}{
		{"max_outbox_per_execution 0", func(c *codec.RuntimeConfig) { c.MaxOutboxPerExecution = 0 }, func(eff *codec.ContractEffects) {}},
		{"max_topics_per_event 0", func(c *codec.RuntimeConfig) { c.MaxTopicsPerEvent = 0 },
			func(eff *codec.ContractEffects) { eff.Events[0].Topics = []types.Hash{{1}} }},
		{"max_event_data_size below the event data", func(c *codec.RuntimeConfig) { c.MaxEventDataSize = uint32(len("event-data")) - 1 }, func(eff *codec.ContractEffects) {}},
		{"max_state_value_size below a state value", func(c *codec.RuntimeConfig) { c.MaxStateValueSize = 1 }, func(eff *codec.ContractEffects) {}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := baseSettlement()
			s.GasBudget = 100_000_000
			cfg := codec.Phase1RuntimeConfig()
			row.edit(&cfg)
			s.RuntimeConfig = cfg
			eff := validEffects(s, 500)
			row.shape(&eff)
			blob, err := eff.Encode(codec.Phase1RuntimeConfig())
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: 1000, ResultBlob: blob})
			if err != nil || got.Status != codec.StatusRuntimeFault {
				t.Fatalf("settle = %v, %v; want RUNTIME_FAULT", got.Status, err)
			}
		})
	}
}

// TestSettleStep5aDebitBound covers the bound on a contract withdrawal
// in the deposit asset plus the deposit refund, which leaves in the same
// asset and shares the batch's withdrawal debit.
func TestSettleStep5aDebitBound(t *testing.T) {
	const metered = uint64(1000)
	maxU256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	U := withdrawalAsset(7)

	settle := func(t *testing.T, withdrawn *big.Int, asset codec.AssetID, claimed uint64) (domain.Effects, codec.ContractEffects, settlement) {
		t.Helper()
		s := baseSettlement()
		s.DepositAsset = U
		s.DepositAmount = u256(2)
		s.Caps = capFunc(func(codec.AssetID) (codec.U256, error) { return u256FromBig(t, maxU256), nil })
		eff := validEffects(s, 0)
		eff.Outbox = []codec.OutboxMessage{{
			SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: 0,
			Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: asset, Amount: u256FromBig(t, withdrawn)},
		}}
		eff.ClaimedDeposit = u256(claimed)
		seedCovering(t, s, eff)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		return got, eff, s
	}

	t.Run("RefundPushesPastMax", func(t *testing.T) {
		got, eff, s := settle(t, maxU256, U, 1)
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
		if want := s.refund(codec.U256{}, 0); !reflect.DeepEqual(got.OutboxMessages, want) {
			t.Fatalf("OutboxMessages = %+v, want the full refund %+v", got.OutboxMessages, want)
		}
	})

	t.Run("Boundary", func(t *testing.T) {
		got, _, s := settle(t, new(big.Int).Sub(maxU256, big.NewInt(1)), U, 1)
		if got.Status != codec.StatusSuccess || len(got.OutboxMessages) != 2 {
			t.Fatalf("Status = %v with %d messages, want StatusSuccess with 2", got.Status, len(got.OutboxMessages))
		}
		if want := s.refund(u256(1), 1)[0]; !reflect.DeepEqual(got.OutboxMessages[1], want) {
			t.Fatalf("second message = %+v, want the refund %+v", got.OutboxMessages[1], want)
		}
	})

	t.Run("FullClaim", func(t *testing.T) {
		got, _, _ := settle(t, maxU256, U, 2)
		if got.Status != codec.StatusSuccess || len(got.OutboxMessages) != 1 {
			t.Fatalf("Status = %v with %d messages, want StatusSuccess with 1", got.Status, len(got.OutboxMessages))
		}
	})

	t.Run("OtherAsset", func(t *testing.T) {
		got, _, s := settle(t, maxU256, withdrawalAsset(8), 1)
		if got.Status != codec.StatusSuccess || len(got.OutboxMessages) != 2 {
			t.Fatalf("Status = %v with %d messages, want StatusSuccess with 2", got.Status, len(got.OutboxMessages))
		}
		if want := s.refund(u256(1), 1)[0]; !reflect.DeepEqual(got.OutboxMessages[1], want) {
			t.Fatalf("last message = %+v, want the refund %+v", got.OutboxMessages[1], want)
		}
	})
}

// TestSettleBurn covers a contract's L1Burn: step 4a debits it from the custody balance with
// the contract's withdrawals, step 5a counts it toward the cap and the asset footprint, and a
// burn of amount 0 is not relayable.
func TestSettleBurn(t *testing.T) {
	const metered = uint64(1000)
	a := withdrawalAsset(1)
	message := func(s settlement, i uint32, target codec.OutboxTarget) codec.OutboxMessage {
		return codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: i, Target: target}
	}
	burn := func(s settlement, i uint32, asset codec.AssetID, amount uint64) codec.OutboxMessage {
		return message(s, i, codec.L1Burn{Asset: asset, Amount: u256(amount)})
	}
	withdraw := func(s settlement, i uint32, asset codec.AssetID, amount uint64) codec.OutboxMessage {
		return message(s, i, codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: asset, Amount: u256(amount)})
	}
	effects := func(s settlement, ms ...codec.OutboxMessage) codec.ContractEffects {
		return codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, Outbox: ms}
	}
	settle := func(t *testing.T, s settlement, eff codec.ContractEffects) domain.Effects {
		t.Helper()
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		return got
	}
	assertFault := func(t *testing.T, s settlement, eff codec.ContractEffects, got domain.Effects) {
		t.Helper()
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
		assertRefundOnlyShape(t, s, got)
	}

	t.Run("DebitsTheBalance", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAsset = a
		seedBalance(t, s, a, big.NewInt(1000))
		eff := effects(s, burn(s, 0, a, 300))
		got := settle(t, s, eff)
		if got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", got.Status)
		}
		if len(got.OutboxMessages) < 1 || got.OutboxMessages[0].Target != eff.Outbox[0].Target || got.OutboxMessages[0].OutboxIndex != 0 {
			t.Fatalf("OutboxMessages = %+v, want the burn first, unchanged", got.OutboxMessages)
		}
		if len(got.StateDiff) != 1 || got.StateDiff[0].Path != custodyPath(s.ContractID, a) || !bytes.Equal(got.StateDiff[0].Value, custodyLeaf(t, big.NewInt(700))) {
			t.Fatalf("StateDiff = %+v, want the custody balance 700", got.StateDiff)
		}
	})

	t.Run("ZeroAmount", func(t *testing.T) {
		s := baseSettlement()
		eff := effects(s, burn(s, 0, a, 0))
		assertFault(t, s, eff, settle(t, s, eff))
	})

	t.Run("ZeroAmountPrecedesReservedKeyCheck", func(t *testing.T) {
		s := baseSettlement()
		eff := effects(s, burn(s, 0, a, 0))
		eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}}
		if got := settle(t, s, eff); got.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %v, want StatusRuntimeFault (step 2 precedes step 3)", got.Status)
		}
	})

	t.Run("WithdrawalAndBurnShareTheBalance", func(t *testing.T) {
		s := baseSettlement()
		seedBalance(t, s, a, big.NewInt(1000))
		eff := effects(s, withdraw(s, 0, a, 600), burn(s, 1, a, 401))
		assertFault(t, s, eff, settle(t, s, eff))
	})

	t.Run("WithdrawalAndBurnShareTheCap", func(t *testing.T) {
		s := baseSettlement()
		rec := &capRecorder{v: u256(1000)}
		s.Caps = rec
		seedBalance(t, s, a, big.NewInt(2000))
		eff := effects(s, withdraw(s, 0, a, 600), burn(s, 1, a, 401))
		assertFault(t, s, eff, settle(t, s, eff))
		if want := [][]codec.AssetID{{a}}; !reflect.DeepEqual(rec.calls, want) {
			t.Fatalf("cap lookups = %x, want one call with %x", rec.calls, want)
		}
	})

	t.Run("BurnCountsTowardTheFootprint", func(t *testing.T) {
		s := baseSettlement()
		s.DepositAmount = codec.U256{}
		rec := &capRecorder{v: u256(1000)}
		s.Caps = rec
		var ms []codec.OutboxMessage
		for i := 0; i < codec.MaxAssetsPerBatch; i++ {
			ms = append(ms, withdraw(s, uint32(i), withdrawalAsset(byte(i+1)), 1))
		}
		ms = append(ms, burn(s, uint32(codec.MaxAssetsPerBatch), withdrawalAsset(byte(codec.MaxAssetsPerBatch+1)), 1))
		eff := effects(s, ms...)
		seedCovering(t, s, eff)
		assertFault(t, s, eff, settle(t, s, eff))
		if len(rec.calls) != 0 {
			t.Fatalf("cap lookups = %x, want none (the footprint check precedes the lookup)", rec.calls)
		}
	})
}

// TestSettleRelayability covers step 2's relayability fault: a contract
// withdrawal or burn of amount 0, and a withdrawal to an embedded
// contract address, are RUNTIME_FAULT. The runtime-emitted refund is
// not checked.
func TestSettleRelayability(t *testing.T) {
	const metered = uint64(1000)
	s := baseSettlement()
	withdrawTo := func(eff codec.ContractEffects, to types.Address, amount uint64) codec.ContractEffects {
		eff.Outbox = append(eff.Outbox, codec.OutboxMessage{
			SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(len(eff.Outbox)),
			Target: codec.L1Withdrawal{RecipientL1: to, Asset: withdrawalAsset(1), Amount: u256(amount)},
		})
		return eff
	}
	settle := func(t *testing.T, s settlement, eff codec.ContractEffects) domain.Effects {
		t.Helper()
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil {
			t.Fatalf("settle: %v", err)
		}
		return got
	}
	assertFault := func(t *testing.T, got domain.Effects, eff codec.ContractEffects) {
		t.Helper()
		if got.Status != codec.StatusRuntimeFault || got.GasUsed != blobMetered(t, metered, eff) {
			t.Fatalf("Status/GasUsed = %v/%d, want RuntimeFault/%d", got.Status, got.GasUsed, blobMetered(t, metered, eff))
		}
		assertRefundOnlyShape(t, s, got)
	}

	t.Run("ZeroAmountWithdrawal", func(t *testing.T) {
		eff := withdrawTo(validEffects(s, 0), types.Address{0, 1}, 0)
		assertFault(t, settle(t, s, eff), eff)
	})

	t.Run("EmbeddedRecipient", func(t *testing.T) {
		covered := baseSettlement()
		eff := withdrawTo(validEffects(covered, 0), types.Address{1}, 1)
		seedCovering(t, covered, eff)
		assertFault(t, settle(t, covered, eff), eff)
	})

	t.Run("RelayableWithdrawal", func(t *testing.T) {
		fresh := baseSettlement()
		eff := withdrawTo(validEffects(fresh, 0), types.Address{0, 1}, 1)
		seedCovering(t, fresh, eff)
		if got := settle(t, fresh, eff); got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", got.Status)
		}
	})

	t.Run("PrecedesReservedKeyCheck", func(t *testing.T) {
		eff := withdrawTo(validEffects(s, 0), types.Address{0, 1}, 0)
		eff.StateDiff = []codec.LocalStateDiffEntry{{LocalKey: keyCodeHash, Value: []byte{1}}}
		if got := settle(t, s, eff); got.Status != codec.StatusRuntimeFault {
			t.Fatalf("Status = %v, want StatusRuntimeFault (step 2 precedes step 3)", got.Status)
		}
	})

	t.Run("RefundToEmbeddedSenderIsKept", func(t *testing.T) {
		embedded := baseSettlement()
		embedded.L1Sender = types.Address{1}
		got := settle(t, embedded, validEffects(embedded, 0))
		if got.Status != codec.StatusSuccess {
			t.Fatalf("Status = %v, want StatusSuccess", got.Status)
		}
		if want := embedded.refund(codec.U256{}, 1); len(got.OutboxMessages) != 2 || !reflect.DeepEqual(got.OutboxMessages[1:], want) {
			t.Fatalf("OutboxMessages = %+v, want the refund %+v after the contract's message", got.OutboxMessages, want)
		}
	})
}

// TestCustodyPath pins the custody leaf's key: SHA3-256(contract_id || 0x0006 || asset_id).
func TestCustodyPath(t *testing.T) {
	a := withdrawalAsset(1)
	want := domain.Path(crypto.Hash(testContractID[:], []byte{0x00, 0x06}, a[:]))
	if got := custodyPath(testContractID, a); got != want {
		t.Fatalf("custodyPath = %x, want %x", got, want)
	}
	if custodyPath(testContractID, a) == derive(testContractID, keyQuota) {
		t.Fatal("the custody path equals the quota path")
	}
	if custodyPath(testContractID, a) == custodyPath(testOtherHash, a) {
		t.Fatal("the custody path does not depend on the contract")
	}
	if custodyPath(testContractID, a) == custodyPath(testContractID, withdrawalAsset(2)) {
		t.Fatal("the custody path does not depend on the asset")
	}
}

// custodyCase is one TestSettleCustody case. Asset A is the deposit asset and sorts before B.
type custodyCase struct {
	name      string
	pre       map[string]*big.Int // seeded balances of the executing contract, by "A" or "B"
	preLeaf   map[string][]byte   // raw leaves that replace pre's, by "A" or "B"
	other     map[string]*big.Int // seeded balances of another contract
	claim     uint64
	withdraw  [][2]uint64 // {asset 1 or 2, amount}
	delivery  bool        // an L2 delivery instead of any withdrawal
	want      codec.Status
	entries   map[string]*big.Int // custody entries on SUCCESS: a nil value is a deletion
	reads     []string            // custody leaves of the executing contract that must be read
	noReads   bool                // no custody leaf of the executing contract is read
	noCapCall bool
	wantErr   bool
}

func TestSettleCustody(t *testing.T) {
	const metered = uint64(1000)
	assets := map[string]codec.AssetID{"A": withdrawalAsset(1), "B": withdrawalAsset(2)}
	big1000 := big.NewInt(1000)
	maxU256 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1))
	b := big.NewInt

	rows := []custodyCase{
		{name: "WithdrawFromBalance", pre: map[string]*big.Int{"A": big1000}, withdraw: [][2]uint64{{1, 400}},
			want: codec.StatusSuccess, entries: map[string]*big.Int{"A": b(600)}, reads: []string{"A"}},
		{name: "WithdrawWholeBalance", pre: map[string]*big.Int{"A": big1000}, withdraw: [][2]uint64{{1, 1000}},
			want: codec.StatusSuccess, entries: map[string]*big.Int{"A": nil}, reads: []string{"A"}},
		{name: "WithdrawOneOverBalance", pre: map[string]*big.Int{"A": big1000}, withdraw: [][2]uint64{{1, 1001}},
			want: codec.StatusRuntimeFault, reads: []string{"A"}, noCapCall: true},
		{name: "ClaimCoversWithdrawal", pre: map[string]*big.Int{"A": b(100)}, claim: 600, withdraw: [][2]uint64{{1, 700}},
			want: codec.StatusSuccess, entries: map[string]*big.Int{"A": nil}, reads: []string{"A"}},
		{name: "ClaimOnly", pre: map[string]*big.Int{"A": b(100)}, claim: 600,
			want: codec.StatusSuccess, entries: map[string]*big.Int{"A": b(700)}, reads: []string{"A"}},
		{name: "NoChangeNoEntry", claim: 400, withdraw: [][2]uint64{{1, 400}},
			want: codec.StatusSuccess, entries: map[string]*big.Int{}, reads: []string{"A"}},
		{name: "DeliveryReadsNothing", delivery: true,
			want: codec.StatusSuccess, entries: map[string]*big.Int{}, noReads: true},
		{name: "ClaimDoesNotCoverOtherAsset", claim: 600, withdraw: [][2]uint64{{2, 1}},
			want: codec.StatusRuntimeFault, reads: []string{"A", "B"}},
		{name: "SecondAssetShort", pre: map[string]*big.Int{"A": b(10), "B": b(10)}, withdraw: [][2]uint64{{1, 11}, {2, 1}},
			want: codec.StatusRuntimeFault, reads: []string{"A", "B"}},
		{name: "FirstAssetShortReadsSecond", pre: map[string]*big.Int{"A": b(10), "B": b(10)}, withdraw: [][2]uint64{{1, 1}, {2, 11}},
			want: codec.StatusRuntimeFault, reads: []string{"A", "B"}},
		{name: "OtherContractsBalanceDoesNotCover", other: map[string]*big.Int{"A": big1000}, withdraw: [][2]uint64{{1, 400}},
			want: codec.StatusRuntimeFault, reads: []string{"A"}},
		{name: "BalanceLeafWidthHalts", preLeaf: map[string][]byte{"A": make([]byte, 31)}, withdraw: [][2]uint64{{1, 1}},
			wantErr: true},
		{name: "ClaimOverflowHalts", pre: map[string]*big.Int{"A": maxU256}, claim: 1,
			wantErr: true},
		{name: "ClaimOverflowWithDebitHalts", pre: map[string]*big.Int{"A": maxU256}, claim: 1, withdraw: [][2]uint64{{1, 1}},
			wantErr: true},
	}

	run := func(t *testing.T, row custodyCase, maxResult uint32) (settlement, codec.ContractEffects, domain.Effects, error, *mapState, *capRecorder) {
		t.Helper()
		s := baseSettlement()
		s.DepositAsset = assets["A"]
		s.DepositAmount = u256(1000)
		rec := &capRecorder{v: u256(1 << 40)}
		s.Caps = rec
		if maxResult != 0 {
			s.RuntimeConfig.MaxExecutionResult = maxResult
		}
		st := &mapState{values: map[domain.Path][]byte{derive(s.ContractID, keyQuota): encodeQuota(1<<20, 0)}}
		s.State = st
		for k, v := range row.pre {
			st.values[custodyPath(s.ContractID, assets[k])] = custodyLeaf(t, v)
		}
		for k, v := range row.preLeaf {
			st.values[custodyPath(s.ContractID, assets[k])] = v
		}
		for k, v := range row.other {
			st.values[custodyPath(testOtherHash, assets[k])] = custodyLeaf(t, v)
		}
		eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, ClaimedDeposit: u256(row.claim)}
		add := func(target codec.OutboxTarget) {
			eff.Outbox = append(eff.Outbox, codec.OutboxMessage{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, OutboxIndex: uint32(len(eff.Outbox)), Target: target})
		}
		if row.delivery {
			add(codec.L2Delivery{TargetContract: testOtherHash})
		}
		for _, w := range row.withdraw {
			add(codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: assets[map[uint64]string{1: "A", 2: "B"}[w[0]]], Amount: u256(w[1])})
		}
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		return s, eff, got, err, st, rec
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s, eff, got, err, st, rec := run(t, row, 0)
			if row.wantErr {
				if err == nil {
					t.Fatalf("settle = %v, nil; want an error", got.Status)
				}
				return
			}
			if err != nil {
				t.Fatalf("settle: %v", err)
			}
			if got.Status != row.want {
				t.Fatalf("Status = %v, want %v", got.Status, row.want)
			}
			if row.want == codec.StatusRuntimeFault {
				if got.GasUsed != blobMetered(t, metered, eff) {
					t.Fatalf("GasUsed = %d, want %d", got.GasUsed, blobMetered(t, metered, eff))
				}
				assertRefundOnlyShape(t, s, got)
			}
			if row.noCapCall && len(rec.calls) != 0 {
				t.Fatalf("cap lookups = %x, want none", rec.calls)
			}
			read := map[domain.Path]bool{}
			for _, p := range st.reads {
				read[p] = true
			}
			for _, k := range row.reads {
				if !read[custodyPath(s.ContractID, assets[k])] {
					t.Errorf("custody leaf %s was not read", k)
				}
			}
			for k, a := range assets {
				if row.noReads && read[custodyPath(s.ContractID, a)] {
					t.Errorf("custody leaf %s was read, want no custody read", k)
				}
				if read[custodyPath(testOtherHash, a)] {
					t.Errorf("another contract's custody leaf %s was read", k)
				}
			}
			if row.want != codec.StatusSuccess {
				return
			}
			want := map[domain.Path][]byte{}
			for k, v := range row.entries {
				if v == nil {
					want[custodyPath(s.ContractID, assets[k])] = nil
				} else {
					want[custodyPath(s.ContractID, assets[k])] = custodyLeaf(t, v)
				}
			}
			gotEntries := map[domain.Path][]byte{}
			for _, e := range got.StateDiff {
				gotEntries[e.Path] = e.Value
			}
			if len(gotEntries) != len(want) {
				t.Fatalf("StateDiff = %v, want exactly the custody entries %v", got.StateDiff, want)
			}
			for p, v := range want {
				gv, ok := gotEntries[p]
				if !ok || (v == nil) != (gv == nil) || !bytes.Equal(v, gv) {
					t.Errorf("custody entry %x = %x (present %v), want %x", p, gv, ok, v)
				}
			}
		})
	}

	t.Run("ResultSizeCountsCustodyEntries", func(t *testing.T) {
		row := custodyCase{pre: map[string]*big.Int{"A": big1000}, withdraw: [][2]uint64{{1, 400}}}
		s, eff, _, _, _, _ := run(t, row, 0)
		outbox := append(append([]codec.OutboxMessage(nil), eff.Outbox...), s.refund(eff.ClaimedDeposit, uint32(len(eff.Outbox)))...)
		without, err := codec.ExecutionResult{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, Outbox: outbox, ClaimedDeposit: eff.ClaimedDeposit}.Encode(s.RuntimeConfig)
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		// One custody entry encodes to key 32 + length 4 + value 32.
		for _, c := range []struct {
			extra uint32
			want  codec.Status
		}{{67, codec.StatusResultTooLarge}, {68, codec.StatusSuccess}} {
			_, _, got, err, _, _ := run(t, row, uint32(len(without))+c.extra)
			if err != nil || got.Status != c.want {
				t.Errorf("MaxExecutionResult = size without the entry + %d: settle = %v, %v; want %v", c.extra, got.Status, err, c.want)
			}
		}
	})
}

func TestSettleCustodyCharges(t *testing.T) {
	const metered = uint64(1000)
	a := withdrawalAsset(1)
	build := func(t *testing.T, claim uint64, withdraw uint64) (settlement, codec.ContractEffects) {
		t.Helper()
		s := baseSettlement()
		s.DepositAsset = a
		s.State = &mapState{values: map[domain.Path][]byte{}}
		eff := codec.ContractEffects{Version: codec.ExecutionResultVersion, GlobalInputIndex: s.GlobalInputIndex, ClaimedDeposit: u256(claim)}
		if withdraw != 0 {
			eff.Outbox = []codec.OutboxMessage{{SourceContract: s.ContractID, InputIndex: s.GlobalInputIndex, Target: codec.L1Withdrawal{RecipientL1: types.Address{0, 1}, Asset: a, Amount: u256(withdraw)}}}
		}
		return s, eff
	}

	t.Run("ClaimIsNotChargedAndNotQuotaCounted", func(t *testing.T) {
		s, eff := build(t, 600, 0)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil || got.Status != codec.StatusSuccess {
			t.Fatalf("settle = %v, %v; want StatusSuccess", got.Status, err)
		}
		if len(got.StateDiff) != 1 || got.StateDiff[0].Path != custodyPath(s.ContractID, a) {
			t.Fatalf("StateDiff = %v, want only the custody entry", got.StateDiff)
		}
		if want := blobMetered(t, metered, eff) + effectCharge(eff); got.GasUsed != want {
			t.Fatalf("GasUsed = %d, want %d (no witness charge for the custody leaf)", got.GasUsed, want)
		}
	})

	t.Run("ShortfallPrecedesEffectCharge", func(t *testing.T) {
		s, eff := build(t, 0, 1001)
		st := s.State.(*mapState)
		st.values[custodyPath(s.ContractID, a)] = custodyLeaf(t, big.NewInt(1000))
		s.GasBudget = blobMetered(t, metered, eff)
		got, err := s.settle(engine.Outcome{Kind: engine.Returned, GasUsed: metered, ResultBlob: encodeEffects(t, eff)})
		if err != nil || got.Status != codec.StatusRuntimeFault {
			t.Fatalf("settle = %v, %v; want RUNTIME_FAULT, not OUT_OF_GAS", got.Status, err)
		}
	})
}
