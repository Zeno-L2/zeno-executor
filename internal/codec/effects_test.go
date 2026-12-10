package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
)

func fillHash(b byte) types.Hash {
	var h types.Hash
	for i := range h {
		h[i] = b
	}
	return h
}

func fillPath(b byte) (p [32]byte) {
	for i := range p {
		p[i] = b
	}
	return p
}

func sampleFrame() ExecutionInputFrame {
	return ExecutionInputFrame{
		ContextVersion: RuntimeProfileVersion,
		ChainID:        fillHash(0x01),
		Caller:         fillHash(0x02),
		ContractID:     fillHash(0x03),
		CodeHash:       fillHash(0x04),
		MomentumHeight: 100,
		MomentumTime:   200,
		MomentumHash:   fillHash(0x05),
		InputIndex:     7,
		DepositAsset:   AssetIDFromZTS(types.ZnnTokenStandard),
		DepositAmount:  U256{31: 42},
		Payload:        []byte("payload"),
	}
}

// TestExecutionInputFrameLayout pins the frame's byte offsets by
// literal numbers, independent of the encoder.
func TestExecutionInputFrameLayout(t *testing.T) {
	f := sampleFrame()
	b, err := f.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if want := 254 + len(f.Payload); len(b) != want {
		t.Fatalf("frame length %d, want %d", len(b), want)
	}
	u64 := func(from int) uint64 { return binary.BigEndian.Uint64(b[from : from+8]) }
	if got := u64(130); got != 100 {
		t.Errorf("momentum_height at 130 = %d, want 100", got)
	}
	if got := u64(138); got != 200 {
		t.Errorf("momentum_time at 138 = %d, want 200", got)
	}
	if want := fillHash(0x05); !bytes.Equal(b[146:178], want[:]) {
		t.Errorf("momentum_hash at 146 = %x, want %x", b[146:178], want[:])
	}
	if got := u64(178); got != 7 {
		t.Errorf("input_index at 178 = %d, want 7", got)
	}
	if got := binary.BigEndian.Uint32(b[250:254]); got != uint32(len(f.Payload)) {
		t.Errorf("payload length at 250 = %d, want %d", got, len(f.Payload))
	}
	if !bytes.Equal(b[254:], []byte("payload")) {
		t.Errorf("payload at 254 = %q, want %q", b[254:], "payload")
	}
}

func TestExecutionInputFrameRoundTrip(t *testing.T) {
	f := sampleFrame()
	b, err := f.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeExecutionInputFrame(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.ContextVersion != f.ContextVersion || got.ChainID != f.ChainID || got.Caller != f.Caller ||
		got.ContractID != f.ContractID || got.CodeHash != f.CodeHash || got.MomentumHeight != f.MomentumHeight ||
		got.MomentumTime != f.MomentumTime || got.MomentumHash != f.MomentumHash || got.InputIndex != f.InputIndex || got.DepositAsset != f.DepositAsset ||
		got.DepositAmount != f.DepositAmount || !bytes.Equal(got.Payload, f.Payload) {
		t.Errorf("got %+v, want %+v", got, f)
	}
}

func TestExecutionInputFrameVersionRejectedFirst(t *testing.T) {
	f := sampleFrame()
	f.ContextVersion = RuntimeProfileVersion + 1
	b, err := f.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	// Corrupt the remainder of the buffer with garbage; the version check must fire before
	// any other byte is interpreted.
	for i := 2; i < len(b); i++ {
		b[i] = 0xFF
	}
	if _, err := DecodeExecutionInputFrame(b); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("got %v, want ErrUnknownVersion", err)
	}
}

func TestExecutionInputFrameTrailingBytes(t *testing.T) {
	f := sampleFrame()
	b, err := f.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b, 0x00)
	if _, err := DecodeExecutionInputFrame(b); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("got %v, want ErrTrailingBytes", err)
	}
}

func sampleEvent(inputIndex uint64, eventIndex uint32) Event {
	return Event{
		ContractID: fillHash(0x10),
		InputIndex: inputIndex,
		EventIndex: eventIndex,
		Topics:     []types.Hash{fillHash(0x20), fillHash(0x21)},
		Data:       []byte("event-data"),
	}
}

func TestEventRoundTrip(t *testing.T) {
	e := sampleEvent(5, 0)
	b, err := e.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeEvent(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.ContractID != e.ContractID || got.InputIndex != e.InputIndex || got.EventIndex != e.EventIndex ||
		!bytes.Equal(got.Data, e.Data) || len(got.Topics) != len(e.Topics) {
		t.Errorf("got %+v, want %+v", got, e)
	}
}

func TestEventOverCapRejected(t *testing.T) {
	t.Run("topics", func(t *testing.T) {
		e := sampleEvent(0, 0)
		e.Topics = make([]types.Hash, MaxTopicsPerEvent+1)
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})
	t.Run("data", func(t *testing.T) {
		e := sampleEvent(0, 0)
		e.Data = make([]byte, MaxEventDataSize+1)
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})
}

func TestEventTrailingBytes(t *testing.T) {
	e := sampleEvent(0, 0)
	b, err := e.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b, 0x00)
	if _, err := DecodeEvent(b, Phase1RuntimeConfig()); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("got %v, want ErrTrailingBytes", err)
	}
}

func sampleL2Delivery(inputIndex uint64, outboxIndex uint32) OutboxMessage {
	return OutboxMessage{
		SourceContract: fillHash(0x30),
		InputIndex:     inputIndex,
		OutboxIndex:    outboxIndex,
		Target:         L2Delivery{TargetContract: fillHash(0x40)},
		Payload:        []byte("msg"),
	}
}

func sampleL1Withdrawal(inputIndex uint64, outboxIndex uint32) OutboxMessage {
	return OutboxMessage{
		SourceContract: fillHash(0x31),
		InputIndex:     inputIndex,
		OutboxIndex:    outboxIndex,
		Target: L1Withdrawal{
			RecipientL1: types.Address{1, 2, 3},
			Asset:       AssetIDFromZTS(types.ZnnTokenStandard),
			Amount:      U256{31: 9},
		},
		Payload: nil,
	}
}

func sampleL1Burn(inputIndex uint64, outboxIndex uint32) OutboxMessage {
	return OutboxMessage{
		SourceContract: fillHash(0x32),
		InputIndex:     inputIndex,
		OutboxIndex:    outboxIndex,
		Target: L1Burn{
			Asset:  AssetIDFromZTS(types.ZnnTokenStandard),
			Amount: U256{31: 7},
		},
		Payload: nil,
	}
}

func TestOutboxMessageRoundTrip(t *testing.T) {
	for _, m := range []OutboxMessage{sampleL2Delivery(1, 0), sampleL1Withdrawal(2, 1), sampleL1Burn(3, 2)} {
		b, err := m.Encode()
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		got, err := DecodeOutboxMessage(b)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		if got.SourceContract != m.SourceContract || got.InputIndex != m.InputIndex ||
			got.OutboxIndex != m.OutboxIndex || got.Target.Kind() != m.Target.Kind() {
			t.Errorf("got %+v, want %+v", got, m)
		}
		if got.Target != m.Target {
			t.Errorf("Target = %+v, want %+v", got.Target, m.Target)
		}
	}
}

func TestOutboxMessageInvalidKind(t *testing.T) {
	m := sampleL2Delivery(0, 0)
	b, err := m.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b[44] = 3 // kind byte: source_contract(32) + input_index(8) + outbox_index(4) = offset 44
	if _, err := DecodeOutboxMessage(b); !errors.Is(err, ErrInvalidKind) {
		t.Fatalf("got %v, want ErrInvalidKind", err)
	}
}

func TestOutboxMessageWithdrawalPayloadRejected(t *testing.T) {
	m := sampleL1Withdrawal(0, 0)
	m.Payload = []byte{0x01}
	if _, err := m.Encode(); !errors.Is(err, ErrNonEmptyWithdrawalPayload) {
		t.Fatalf("Encode: got %v, want ErrNonEmptyWithdrawalPayload", err)
	}

	// Craft the decode-side rejection directly, since Encode already refuses it.
	good := sampleL1Withdrawal(0, 0)
	b, err := good.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b[:len(b)-4], 0, 0, 0, 1, 0xFF) // rewrite the zero-length payload as one byte
	if _, err := DecodeOutboxMessage(b); !errors.Is(err, ErrNonEmptyWithdrawalPayload) {
		t.Fatalf("Decode: got %v, want ErrNonEmptyWithdrawalPayload", err)
	}
}

func TestOutboxMessageBurnEncodedSize(t *testing.T) {
	b, err := sampleL1Burn(0, 0).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(b) != 113 {
		t.Fatalf("encoded length %d, want 113", len(b))
	}
}

func TestOutboxMessageBurnPayloadRejected(t *testing.T) {
	m := sampleL1Burn(0, 0)
	m.Payload = []byte{0x01}
	if _, err := m.Encode(); !errors.Is(err, ErrNonEmptyBurnPayload) {
		t.Fatalf("Encode: got %v, want ErrNonEmptyBurnPayload", err)
	}

	good := sampleL1Burn(0, 0)
	b, err := good.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b[:len(b)-4], 0, 0, 0, 1, 0xFF) // rewrite the zero-length payload as one byte
	if _, err := DecodeOutboxMessage(b); !errors.Is(err, ErrNonEmptyBurnPayload) {
		t.Fatalf("Decode: got %v, want ErrNonEmptyBurnPayload", err)
	}
}

func TestOutboxMessageBurnInvalidAsset(t *testing.T) {
	m := sampleL1Burn(0, 0)
	bad := AssetIDFromZTS(types.ZnnTokenStandard)
	bad[0] = 1
	m.Target = L1Burn{Asset: bad, Amount: U256{31: 7}}
	if _, err := m.Encode(); !errors.Is(err, ErrInvalidAssetID) {
		t.Fatalf("Encode: got %v, want ErrInvalidAssetID", err)
	}

	b, err := sampleL1Burn(0, 0).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b[45] = 1 // first asset byte follows the kind byte
	if _, err := DecodeOutboxMessage(b); !errors.Is(err, ErrInvalidAssetID) {
		t.Fatalf("Decode: got %v, want ErrInvalidAssetID", err)
	}
}

func TestOutboxMessageBurnTruncatedAndTrailingRejected(t *testing.T) {
	b, err := sampleL1Burn(0, 0).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if _, err := DecodeOutboxMessage(b[:len(b)-1]); err == nil {
		t.Fatal("Decode of a burn missing its last byte succeeded")
	}
	if _, err := DecodeOutboxMessage(append(append([]byte{}, b...), 0)); err == nil {
		t.Fatal("Decode of a burn with a trailing byte succeeded")
	}
}

func TestOutboxMessageNilTarget(t *testing.T) {
	m := OutboxMessage{SourceContract: fillHash(0x01)}
	if _, err := m.Encode(); !errors.Is(err, ErrInvalidKind) {
		t.Fatalf("got %v, want ErrInvalidKind", err)
	}
}

func TestOutboxIDDeterministic(t *testing.T) {
	a := OutboxID(1, 2, 3, 4)
	b := OutboxID(1, 2, 3, 4)
	if a != b {
		t.Fatalf("OutboxID not deterministic: %x != %x", a, b)
	}
	c := OutboxID(1, 2, 3, 5)
	if a == c {
		t.Fatalf("OutboxID collided across different outbox_index")
	}
}

// TestOutboxIDPreimageFormat independently re-derives the preimage
// bytes (domainId:u32 || batchId:u64 || inputIndex:u64 ||
// outboxIndex:u32) with plain encoding/binary calls, never via the
// codec's writer, to pin the field widths and order (domainId as u32).
func TestOutboxIDPreimageFormat(t *testing.T) {
	domainID := uint32(7)
	batchID := uint64(1234)
	inputIndex := uint64(5678)
	outboxIndex := uint32(9)

	var preimage []byte
	b4 := make([]byte, 4)
	b8 := make([]byte, 8)
	binary.BigEndian.PutUint32(b4, domainID)
	preimage = append(preimage, b4...)
	binary.BigEndian.PutUint64(b8, batchID)
	preimage = append(preimage, b8...)
	binary.BigEndian.PutUint64(b8, inputIndex)
	preimage = append(preimage, b8...)
	binary.BigEndian.PutUint32(b4, outboxIndex)
	preimage = append(preimage, b4...)

	want := crypto.Hash(preimage)
	got := OutboxID(domainID, batchID, inputIndex, outboxIndex)
	if !bytes.Equal(got[:], want) {
		t.Fatalf("OutboxID preimage mismatch: got %x, want SHA3-256(%x) = %x", got, preimage, want)
	}
}

func sampleContractEffects(globalInputIndex uint64) ContractEffects {
	return ContractEffects{
		Version:          ExecutionResultVersion,
		GlobalInputIndex: globalInputIndex,
		StateDiff: []LocalStateDiffEntry{
			{LocalKey: []byte("k2"), Value: []byte("v2")},
			{LocalKey: []byte("k1"), Value: nil},
		},
		Events:         []Event{sampleEvent(globalInputIndex, 0)},
		Outbox:         []OutboxMessage{sampleL2Delivery(globalInputIndex, 0)},
		ReturnData:     []byte("return"),
		ClaimedDeposit: U256{31: 5},
	}
}

func TestContractEffectsRoundTrip(t *testing.T) {
	c := sampleContractEffects(3)
	b, err := c.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeContractEffects(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Version != c.Version || got.GlobalInputIndex != c.GlobalInputIndex ||
		len(got.StateDiff) != len(c.StateDiff) || !bytes.Equal(got.ReturnData, c.ReturnData) ||
		got.ClaimedDeposit != c.ClaimedDeposit {
		t.Errorf("got %+v, want %+v", got, c)
	}
	if got.StateDiff[0].Value == nil || got.StateDiff[1].Value != nil {
		t.Errorf("local StateDiff order/nil-ness not preserved: %+v", got.StateDiff)
	}
}

func TestContractEffectsVersionMismatchReadsNoFurtherField(t *testing.T) {
	c := sampleContractEffects(0)
	c.Version = ExecutionResultVersion + 1
	// Encode manually since c.Encode() would itself reject the bad version.
	w := &writer{}
	w.u16(c.Version)
	w.raw([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}) // garbage globalInputIndex
	if _, err := DecodeContractEffects(w.buf, Phase1RuntimeConfig()); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("got %v, want ErrUnknownVersion", err)
	}
}

func TestContractEffectsTruncatedClaimedDeposit(t *testing.T) {
	c := sampleContractEffects(0)
	b, err := c.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	truncated := b[:len(b)-1]
	if _, err := DecodeContractEffects(truncated, Phase1RuntimeConfig()); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want ErrTruncated", err)
	}
}

func TestStateValuePresentEmptyVsEmptyVsReserved(t *testing.T) {
	t.Run("present-empty", func(t *testing.T) {
		w := &writer{}
		if err := writeStateValue(w, []byte{}, Phase1RuntimeConfig()); err != nil {
			t.Fatalf("writeStateValue: %v", err)
		}
		r := newReader(w.buf)
		v, err := readStateValue(r, Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("readStateValue: %v", err)
		}
		if v == nil || len(v) != 0 {
			t.Fatalf("got %v, want non-nil empty", v)
		}
	})

	t.Run("EMPTY sentinel decodes nil", func(t *testing.T) {
		w := &writer{}
		if err := writeStateValue(w, nil, Phase1RuntimeConfig()); err != nil {
			t.Fatalf("writeStateValue: %v", err)
		}
		r := newReader(w.buf)
		v, err := readStateValue(r, Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("readStateValue: %v", err)
		}
		if v != nil {
			t.Fatalf("got %v, want nil", v)
		}
	})

	t.Run("reserved length rejected", func(t *testing.T) {
		w := &writer{}
		w.u32(MaxStateValueSize + 1)
		r := newReader(w.buf)
		if _, err := readStateValue(r, Phase1RuntimeConfig()); !errors.Is(err, ErrReservedLength) {
			t.Fatalf("got %v, want ErrReservedLength", err)
		}
	})

	t.Run("reserved length just below sentinel rejected", func(t *testing.T) {
		w := &writer{}
		w.u32(0xFFFFFFFE)
		r := newReader(w.buf)
		if _, err := readStateValue(r, Phase1RuntimeConfig()); !errors.Is(err, ErrReservedLength) {
			t.Fatalf("got %v, want ErrReservedLength", err)
		}
	})

	t.Run("encode rejects over-limit value", func(t *testing.T) {
		w := &writer{}
		if err := writeStateValue(w, make([]byte, MaxStateValueSize+1), Phase1RuntimeConfig()); !errors.Is(err, ErrReservedLength) {
			t.Fatalf("got %v, want ErrReservedLength", err)
		}
	})
}

func TestDerivedStateDiffUnsortedAndDuplicate(t *testing.T) {
	pathOf := func(b byte) (p [32]byte) {
		return fillPath(b)
	}

	t.Run("unsorted rejected", func(t *testing.T) {
		entries := []StateDiffEntry{{Key: pathOf(2), Value: []byte{1}}, {Key: pathOf(1), Value: []byte{2}}}
		w := &writer{}
		if err := writeDerivedStateDiffList(w, entries, Phase1RuntimeConfig()); !errors.Is(err, ErrNotSorted) {
			t.Fatalf("got %v, want ErrNotSorted", err)
		}
	})

	t.Run("duplicate rejected", func(t *testing.T) {
		entries := []StateDiffEntry{{Key: pathOf(1), Value: []byte{1}}, {Key: pathOf(1), Value: []byte{2}}}
		w := &writer{}
		if err := writeDerivedStateDiffList(w, entries, Phase1RuntimeConfig()); !errors.Is(err, ErrDuplicateKey) {
			t.Fatalf("got %v, want ErrDuplicateKey", err)
		}
	})

	t.Run("decode side rejects unsorted", func(t *testing.T) {
		w := &writer{}
		w.u32(2)
		_ = encodeStateDiffEntry(w, StateDiffEntry{Key: pathOf(2), Value: []byte{}}, Phase1RuntimeConfig())
		_ = encodeStateDiffEntry(w, StateDiffEntry{Key: pathOf(1), Value: []byte{}}, Phase1RuntimeConfig())
		r := newReader(w.buf)
		if _, err := readDerivedStateDiffList(r, Phase1RuntimeConfig()); !errors.Is(err, ErrNotSorted) {
			t.Fatalf("got %v, want ErrNotSorted", err)
		}
	})
}

func sampleExecutionResult(globalInputIndex uint64) ExecutionResult {
	return ExecutionResult{
		Version:          ExecutionResultVersion,
		GlobalInputIndex: globalInputIndex,
		PreStateRoot:     fillHash(0x50),
		PostStateRoot:    fillHash(0x51),
		StateDiff: []StateDiffEntry{
			{Key: fillPath(0x01), Value: []byte("a")},
			{Key: fillPath(0x02), Value: nil},
		},
		Events:         []Event{sampleEvent(globalInputIndex, 0)},
		Outbox:         []OutboxMessage{sampleL2Delivery(globalInputIndex, 0)},
		ReturnData:     []byte("ret"),
		ClaimedDeposit: U256{31: 3},
	}
}

func TestExecutionResultRoundTrip(t *testing.T) {
	e := sampleExecutionResult(9)
	b, err := e.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeExecutionResult(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Version != e.Version || got.GlobalInputIndex != e.GlobalInputIndex ||
		got.PreStateRoot != e.PreStateRoot || got.PostStateRoot != e.PostStateRoot ||
		len(got.StateDiff) != len(e.StateDiff) || got.ClaimedDeposit != e.ClaimedDeposit {
		t.Errorf("got %+v, want %+v", got, e)
	}
}

func TestEventAndOutboxIndexMismatch(t *testing.T) {
	t.Run("event index gap", func(t *testing.T) {
		e := sampleExecutionResult(1)
		e.Events = []Event{sampleEvent(1, 1)} // must start at 0
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrIndexGap) {
			t.Fatalf("got %v, want ErrIndexGap", err)
		}
	})

	t.Run("event input index mismatch", func(t *testing.T) {
		e := sampleExecutionResult(1)
		e.Events = []Event{sampleEvent(2, 0)} // disagrees with GlobalInputIndex
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrIndexMismatch) {
			t.Fatalf("got %v, want ErrIndexMismatch", err)
		}
	})

	t.Run("outbox index gap", func(t *testing.T) {
		e := sampleExecutionResult(1)
		e.Outbox = []OutboxMessage{sampleL2Delivery(1, 1)}
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrIndexGap) {
			t.Fatalf("got %v, want ErrIndexGap", err)
		}
	})

	t.Run("outbox input index mismatch", func(t *testing.T) {
		e := sampleExecutionResult(1)
		e.Outbox = []OutboxMessage{sampleL2Delivery(2, 0)}
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrIndexMismatch) {
			t.Fatalf("got %v, want ErrIndexMismatch", err)
		}
	})

	t.Run("decode side rejects event input index mismatch", func(t *testing.T) {
		b := rawExecutionResult(1, []Event{sampleEvent(2, 0)}, nil)
		if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrIndexMismatch) {
			t.Fatalf("got %v, want ErrIndexMismatch", err)
		}
	})

	t.Run("decode side rejects event index gap", func(t *testing.T) {
		b := rawExecutionResult(1, []Event{sampleEvent(1, 1)}, nil)
		if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrIndexGap) {
			t.Fatalf("got %v, want ErrIndexGap", err)
		}
	})

	t.Run("decode side rejects outbox input index mismatch", func(t *testing.T) {
		b := rawExecutionResult(1, nil, []OutboxMessage{sampleL2Delivery(2, 0)})
		if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrIndexMismatch) {
			t.Fatalf("got %v, want ErrIndexMismatch", err)
		}
	})

	t.Run("decode side rejects outbox index gap", func(t *testing.T) {
		b := rawExecutionResult(1, nil, []OutboxMessage{sampleL2Delivery(1, 1)})
		if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrIndexGap) {
			t.Fatalf("got %v, want ErrIndexGap", err)
		}
	})
}

// rawExecutionResult hand-builds a canonical ExecutionResult encoding with the given events
// and outbox messages written verbatim via encodeEventBody/encodeOutboxMessageBody, bypassing
// writeEventList/writeOutboxList's index checks — Encode refuses to emit such bytes, so this
// is the only way to construct them for a decode-side rejection test.
func rawExecutionResult(globalInputIndex uint64, events []Event, outbox []OutboxMessage) []byte {
	w := &writer{}
	w.u16(ExecutionResultVersion)
	w.u64(globalInputIndex)
	w.hash(fillHash(0x50))
	w.hash(fillHash(0x51))
	w.u32(0) // empty derived state diff list

	w.u32(uint32(len(events)))
	for _, e := range events {
		if err := encodeEventBody(w, e, Phase1RuntimeConfig()); err != nil {
			panic(err)
		}
	}

	w.u32(uint32(len(outbox)))
	for _, m := range outbox {
		if err := encodeOutboxMessageBody(w, m); err != nil {
			panic(err)
		}
	}

	w.bytes([]byte("ret"))
	w.u256(U256{31: 3})
	return w.buf
}

func TestEventListOverCapRejected(t *testing.T) {
	e := sampleExecutionResult(0)
	e.Events = make([]Event, MaxEventsPerExecution+1)
	for i := range e.Events {
		e.Events[i] = sampleEvent(0, uint32(i))
	}

	t.Run("encode", func(t *testing.T) {
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("decode", func(t *testing.T) {
		b := rawExecutionResult(0, e.Events, nil)
		if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})
}

func TestOutboxListOverCapRejected(t *testing.T) {
	e := sampleExecutionResult(0)
	e.Outbox = make([]OutboxMessage, MaxOutboxPerResult+1)
	for i := range e.Outbox {
		e.Outbox[i] = sampleL2Delivery(0, uint32(i))
	}

	t.Run("encode", func(t *testing.T) {
		if _, err := e.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("decode", func(t *testing.T) {
		b := rawExecutionResult(0, nil, e.Outbox)
		if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})
}

// TestExecutionResultOutboxAtMaxPerResultAccepted freezes the outbox
// exemption: an ExecutionResult carrying exactly MaxOutboxPerResult
// messages (the contract's own MaxOutboxPerExecution plus the
// runtime's refund slot) round-trips.
func TestExecutionResultOutboxAtMaxPerResultAccepted(t *testing.T) {
	e := sampleExecutionResult(0)
	e.Outbox = make([]OutboxMessage, MaxOutboxPerResult)
	for i := range e.Outbox {
		e.Outbox[i] = sampleL2Delivery(0, uint32(i))
	}
	b, err := e.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeExecutionResult(b, Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(got.Outbox) != MaxOutboxPerResult {
		t.Errorf("got %d outbox messages, want %d", len(got.Outbox), MaxOutboxPerResult)
	}
}

// rawContractEffects hand-builds a canonical ContractEffects encoding with the given outbox
// messages written verbatim via encodeOutboxMessageBody, bypassing writeOutboxList's count
// check — Encode refuses to emit such bytes, so this is the only way to construct them for a
// decode-side rejection test.
func rawContractEffects(globalInputIndex uint64, outbox []OutboxMessage) []byte {
	w := &writer{}
	w.u16(ExecutionResultVersion)
	w.u64(globalInputIndex)
	w.u32(0) // empty local state diff list
	w.u32(0) // empty event list

	w.u32(uint32(len(outbox)))
	for _, m := range outbox {
		if err := encodeOutboxMessageBody(w, m); err != nil {
			panic(err)
		}
	}

	w.bytes([]byte("ret"))
	w.u256(U256{31: 3})
	return w.buf
}

func TestContractEffectsOutboxOverCapRejected(t *testing.T) {
	c := sampleContractEffects(0)
	c.Outbox = make([]OutboxMessage, MaxOutboxPerExecution+1)
	for i := range c.Outbox {
		c.Outbox[i] = sampleL2Delivery(0, uint32(i))
	}

	t.Run("encode", func(t *testing.T) {
		if _, err := c.Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("decode", func(t *testing.T) {
		b := rawContractEffects(0, c.Outbox)
		if _, err := DecodeContractEffects(b, Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})
}

func TestOutboxMessagePayloadOverCapRejected(t *testing.T) {
	m := sampleL2Delivery(0, 0)
	m.Payload = make([]byte, MaxOutboxPayloadSize+1)
	if _, err := m.Encode(); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("got %v, want ErrLimitExceeded", err)
	}
}

func TestExecutionResultTrailingBytes(t *testing.T) {
	e := sampleExecutionResult(0)
	b, err := e.Encode(Phase1RuntimeConfig())
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b, 0x00)
	if _, err := DecodeExecutionResult(b, Phase1RuntimeConfig()); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("got %v, want ErrTrailingBytes", err)
	}
}

// TestContractEffectsOneGrammar pins that DecodeContractEffects and
// Encode use the 7-field grammar alone: a blob that also parses as a
// 9-field ExecutionResult is a valid ContractEffects.
func TestContractEffectsOneGrammar(t *testing.T) {
	cfg := Phase1RuntimeConfig()

	// The ExecutionResult reading of the 80 bytes after the version and
	// index is preStateRoot, postStateRoot and four zero list counts.
	// The ContractEffects reading is one present-empty StateDiff entry
	// with key AA BB CC DD, empty event and outbox lists, and a
	// 52-byte ReturnData.
	pinned := &writer{}
	pinned.u16(ExecutionResultVersion)
	pinned.u64(42)
	pinned.u32(1)
	pinned.u32(4)
	pinned.raw([]byte{0xAA, 0xBB, 0xCC, 0xDD})
	pinned.u32(0)
	pinned.u32(0)
	pinned.u32(0)
	pinned.u32(52)
	pinned.raw(make([]byte, 52))
	pinned.raw(make([]byte, 32))
	if len(pinned.buf) != 122 {
		t.Fatalf("constructed blob is %d bytes, want 122", len(pinned.buf))
	}

	// 48 bytes of 0xAB then 16 zero bytes of ReturnData: the zero tail
	// reads as the ExecutionResult's four zero list counts.
	zeroTail := ContractEffects{
		Version:          ExecutionResultVersion,
		GlobalInputIndex: 42,
		ReturnData:       append(bytes.Repeat([]byte{0xAB}, 48), make([]byte, 16)...),
	}
	zeroTailBytes, err := zeroTail.Encode(cfg)
	if err != nil {
		t.Fatalf("Encode zero-tail blob: %v", err)
	}

	// ReturnData of MaxReturnData+65 bytes: the ExecutionResult reading
	// carries MaxReturnData+1 bytes of ReturnData, which
	// DecodeExecutionResult refuses.
	const m = MaxReturnData + 1
	over := &writer{}
	over.u16(ExecutionResultVersion)
	over.u64(42)
	over.raw(make([]byte, 12))
	over.u32(64 + m)
	over.raw(make([]byte, 48))
	over.u32(0)
	over.u32(0)
	over.u32(0)
	over.u32(m)
	over.raw(make([]byte, m))
	over.raw(make([]byte, 32))

	rows := []struct {
		name           string
		blob           []byte
		alsoExecResult bool
	}{
		{"present-empty state diff entry", pinned.buf, true},
		{"return data with a zero tail", zeroTailBytes, true},
		{"return data above MaxReturnData", over.buf, false},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			_, erErr := DecodeExecutionResult(tc.blob, cfg)
			if tc.alsoExecResult && erErr != nil {
				t.Fatalf("DecodeExecutionResult: %v", erErr)
			}
			if !tc.alsoExecResult && !errors.Is(erErr, ErrLimitExceeded) {
				t.Fatalf("DecodeExecutionResult: got %v, want ErrLimitExceeded", erErr)
			}
			c, err := DecodeContractEffects(tc.blob, cfg)
			if err != nil {
				t.Fatalf("DecodeContractEffects: %v", err)
			}
			enc, err := c.Encode(cfg)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if !bytes.Equal(enc, tc.blob) {
				t.Fatalf("re-encoding differs from the blob")
			}
		})
	}

	t.Run("an execution result with non-zero roots still fails", func(t *testing.T) {
		ob, err := sampleExecutionResult(0).Encode(cfg)
		if err != nil {
			t.Fatalf("Encode ordinary: %v", err)
		}
		if _, err := DecodeContractEffects(ob, cfg); err == nil {
			t.Fatalf("expected DecodeContractEffects to reject an ExecutionResult encoding")
		}
	})
}

func TestExecutionResultReturnDataBound(t *testing.T) {
	withReturnData := func(n int) ExecutionResult {
		return ExecutionResult{Version: ExecutionResultVersion, GlobalInputIndex: 42, ReturnData: bytes.Repeat([]byte{0xAB}, n)}
	}

	t.Run("encode refuses MaxReturnData+1", func(t *testing.T) {
		if _, err := withReturnData(MaxReturnData + 1).Encode(Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("decode rejects MaxReturnData+1", func(t *testing.T) {
		enc, err := withReturnData(MaxReturnData).Encode(Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		lenAt := len(enc) - 32 - 4 - MaxReturnData
		over := append([]byte(nil), enc[:len(enc)-32]...)
		binary.BigEndian.PutUint32(over[lenAt:], MaxReturnData+1)
		over = append(over, 0xAB)
		over = append(over, enc[len(enc)-32:]...)
		if _, err := DecodeExecutionResult(over, Phase1RuntimeConfig()); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want ErrLimitExceeded", err)
		}
	})

	t.Run("MaxReturnData round-trips", func(t *testing.T) {
		in := withReturnData(MaxReturnData)
		enc, err := in.Encode(Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("Encode: %v", err)
		}
		out, err := DecodeExecutionResult(enc, Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		if !bytes.Equal(out.ReturnData, in.ReturnData) {
			t.Fatalf("ReturnData = %d bytes, want %d", len(out.ReturnData), len(in.ReturnData))
		}
	})
}
