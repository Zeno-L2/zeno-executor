package codec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
)

func sampleAssetFlowSummary() AssetFlowSummary {
	a1 := AssetIDFromZTS(types.QsrTokenStandard)
	a2 := AssetIDFromZTS(types.ZnnTokenStandard)
	// QSR sorts before ZNN by byte comparison of their canonical AssetID encodings.
	if bytesGreater(a1[:], a2[:]) {
		a1, a2 = a2, a1
	}
	return AssetFlowSummary{
		{Asset: a1, DepositCredit: U256{31: 10}, WithdrawalDebit: U256{31: 1}},
		{Asset: a2, DepositCredit: U256{31: 0}, WithdrawalDebit: U256{31: 2}},
	}
}

func bytesGreater(a, b []byte) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}

func TestAssetFlowSummaryRoundTrip(t *testing.T) {
	s := sampleAssetFlowSummary()
	b, err := s.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeAssetFlowSummary(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(got) != len(s) {
		t.Fatalf("got %d entries, want %d", len(got), len(s))
	}
	for i := range s {
		if got[i] != s[i] {
			t.Errorf("entry %d: got %+v, want %+v", i, got[i], s[i])
		}
	}
}

func TestAssetFlowSummaryUnsortedDuplicateBothZero(t *testing.T) {
	s := sampleAssetFlowSummary()

	t.Run("unsorted", func(t *testing.T) {
		bad := AssetFlowSummary{s[1], s[0]}
		if _, err := bad.Encode(); !errors.Is(err, ErrNotSorted) {
			t.Fatalf("got %v, want ErrNotSorted", err)
		}
	})

	t.Run("duplicate", func(t *testing.T) {
		bad := AssetFlowSummary{s[0], s[0]}
		if _, err := bad.Encode(); !errors.Is(err, ErrDuplicateKey) && !errors.Is(err, ErrNotSorted) {
			t.Fatalf("got %v, want ErrDuplicateKey or ErrNotSorted", err)
		}
	})

	t.Run("both zero", func(t *testing.T) {
		bad := AssetFlowSummary{{Asset: s[0].Asset, DepositCredit: U256{}, WithdrawalDebit: U256{}}}
		if _, err := bad.Encode(); !errors.Is(err, ErrEmptyAssetFlowEntry) {
			t.Fatalf("got %v, want ErrEmptyAssetFlowEntry", err)
		}
	})
}

func TestAssetFlowSummaryOverCap(t *testing.T) {
	var s AssetFlowSummary
	for i := 0; i < MaxAssetsPerBatch+1; i++ {
		var a AssetID
		a[31] = byte(i)
		a[30] = byte(i >> 8)
		s = append(s, AssetFlowEntry{Asset: a, DepositCredit: U256{31: 1}})
	}
	if _, err := s.Encode(); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("got %v, want ErrLimitExceeded", err)
	}
}

func sampleReceipt() Receipt {
	return Receipt{
		Version:       ReceiptVersion,
		InputIndex:    3,
		InputHash:     fillHash(0x01),
		BatchID:       7,
		ContractID:    fillHash(0x02),
		CodeHash:      fillHash(0x03),
		Status:        StatusSuccess,
		GasUsed:       12345,
		AbortCode:     -7,
		StateDiffHash: fillHash(0x04),
		ReturnHash:    fillHash(0x05),
		EventRoot:     fillHash(0x06),
		EventCount:    2,
		OutboxRoot:    fillHash(0x07),
		OutboxCount:   1,
	}
}

func TestReceiptRoundTrip(t *testing.T) {
	rec := sampleReceipt()
	b, err := rec.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeReceipt(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got != rec {
		t.Errorf("got %+v, want %+v", got, rec)
	}
}

func TestReceiptUnknownVersion(t *testing.T) {
	rec := sampleReceipt()
	rec.Version = ReceiptVersion + 1
	w := &writer{}
	w.u16(rec.Version)
	w.raw(make([]byte, 8)) // garbage
	if _, err := DecodeReceipt(w.buf); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("got %v, want ErrUnknownVersion", err)
	}
}

func TestReceiptUnknownStatus(t *testing.T) {
	rec := sampleReceipt()
	b, err := rec.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	// status byte offset: version(2)+input_index(8)+input_hash(32)+batch_id(8)+contract_id(32)+code_hash(32) = 114
	b[114] = 9
	if _, err := DecodeReceipt(b); !errors.Is(err, ErrInvalidStatus) {
		t.Fatalf("got %v, want ErrInvalidStatus", err)
	}
}

func TestReceiptStorageQuotaExceededRoundTrip(t *testing.T) {
	rec := sampleReceipt()
	rec.Status = StatusStorageQuotaExceeded
	b, err := rec.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeReceipt(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got != rec {
		t.Errorf("got %+v, want %+v", got, rec)
	}
	if got.Status.String() != "STORAGE_QUOTA_EXCEEDED" {
		t.Errorf("String: got %q", got.Status.String())
	}
}

func TestReceiptAbortCodeRoundTrip(t *testing.T) {
	for _, abortCode := range []int32{42, -42, 0} {
		rec := sampleReceipt()
		rec.AbortCode = abortCode
		b, err := rec.Encode()
		if err != nil {
			t.Fatalf("Encode(%d): %v", abortCode, err)
		}
		got, err := DecodeReceipt(b)
		if err != nil {
			t.Fatalf("Decode(%d): %v", abortCode, err)
		}
		if got != rec {
			t.Errorf("abort_code %d: got %+v, want %+v", abortCode, got, rec)
		}
	}
}

func TestReceiptVersion1AcceptedVersion2Rejected(t *testing.T) {
	rec := sampleReceipt()
	b, err := rec.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if _, err := DecodeReceipt(b); err != nil {
		t.Fatalf("version 1: %v", err)
	}
	b[1] = 2 // receipt_version = 2, big-endian u16 low byte
	if _, err := DecodeReceipt(b); !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("got %v, want ErrUnknownVersion", err)
	}
}

func TestReceiptTruncated(t *testing.T) {
	rec := sampleReceipt()
	b, err := rec.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if _, err := DecodeReceipt(b[:len(b)-1]); !errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want ErrTruncated", err)
	}
}

func sampleCommitment() BatchCommitment {
	return BatchCommitment{
		Versions: Versions{
			ProtocolVersion: ProtocolVersion,
			OutboxVersion:   OutboxVersion,
			DAModeVersion:   DAModeVersion,
		},
		DomainID:          1,
		BatchID:           2,
		FirstInputSeq:     3,
		LastInputSeq:      4,
		PreStateRoot:      fillHash(0x10),
		PostStateRoot:     fillHash(0x11),
		ReceiptRoot:       fillHash(0x13),
		OutboxRoot:        fillHash(0x15),
		DAHash:            fillHash(0x16),
		DAMode:            0,
		ExecutorID:        types.Address{1, 2, 3, 4},
		SubmittedAtHeight: 0,
		AssetFlowSummary:  sampleAssetFlowSummary(),
		FeeTotal:          U256{30: 0x01, 31: 0x2c},
		ProofData:         nil,
	}
}

func TestBatchCommitmentRoundTrip(t *testing.T) {
	c := sampleCommitment()
	b, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	got, err := DecodeBatchCommitment(b)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(got.AssetFlowSummary) != len(c.AssetFlowSummary) {
		t.Fatalf("asset flow summary: got %d entries, want %d", len(got.AssetFlowSummary), len(c.AssetFlowSummary))
	}
	for i := range c.AssetFlowSummary {
		if got.AssetFlowSummary[i] != c.AssetFlowSummary[i] {
			t.Errorf("asset flow summary %d: got %+v, want %+v", i, got.AssetFlowSummary[i], c.AssetFlowSummary[i])
		}
	}
	if len(got.ProofData) != len(c.ProofData) {
		t.Errorf("proofData length %d, want %d", len(got.ProofData), len(c.ProofData))
	}
	got.AssetFlowSummary, c.AssetFlowSummary = nil, nil
	got.ProofData, c.ProofData = nil, nil
	if !reflect.DeepEqual(got, c) {
		t.Errorf("got %+v, want %+v", got, c)
	}
}

func TestBatchCommitmentFieldValues(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(c *BatchCommitment)
		offset int
		value  []byte
		want   error
	}{
		{"DAMode 1", func(c *BatchCommitment) { c.DAMode = 1 }, 194, []byte{0x01}, ErrInvalidDAMode},
		{"DAMode 255", func(c *BatchCommitment) { c.DAMode = 255 }, 194, []byte{0xff}, ErrInvalidDAMode},
		{"SubmittedAtHeight 1", func(c *BatchCommitment) { c.SubmittedAtHeight = 1 }, 215, []byte{0, 0, 0, 0, 0, 0, 0, 1}, ErrNonZeroSubmittedAtHeight},
		{"SubmittedAtHeight max", func(c *BatchCommitment) { c.SubmittedAtHeight = ^uint64(0) }, 215, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, ErrNonZeroSubmittedAtHeight},
	}
	valid, err := sampleCommitment().Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := sampleCommitment()
			tc.mutate(&c)
			if _, err := c.Encode(); !errors.Is(err, tc.want) {
				t.Errorf("Encode: got %v, want %v", err, tc.want)
			}

			b := append([]byte(nil), valid...)
			copy(b[tc.offset:], tc.value)
			if _, err := DecodeBatchCommitment(b); !errors.Is(err, tc.want) {
				t.Errorf("Decode: got %v, want %v", err, tc.want)
			}
		})
	}
}

// TestBatchCommitmentBothFieldsInvalid holds the DAMode refusal ahead
// of the submittedAtHeight refusal in both directions.
func TestBatchCommitmentBothFieldsInvalid(t *testing.T) {
	c := sampleCommitment()
	c.DAMode = 1
	c.SubmittedAtHeight = 1
	if _, err := c.Encode(); !errors.Is(err, ErrInvalidDAMode) || errors.Is(err, ErrNonZeroSubmittedAtHeight) {
		t.Errorf("Encode: got %v, want ErrInvalidDAMode alone", err)
	}

	valid, err := sampleCommitment().Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b := append([]byte(nil), valid...)
	b[194] = 1
	b[222] = 1
	if _, err := DecodeBatchCommitment(b); !errors.Is(err, ErrInvalidDAMode) || errors.Is(err, ErrNonZeroSubmittedAtHeight) {
		t.Errorf("Decode: got %v, want ErrInvalidDAMode alone", err)
	}
}

// settlementAssetFlowHex is the asset flow summary of the Settlement
// commitment vector.
const settlementAssetFlowHex = "000000020000000000000000000000000000000000000000000004066318c6318c6318c6" +
	"000000000000000000000000000000000000000000000000000000000000000a" +
	"0000000000000000000000000000000000000000000000000000000000000001" +
	"0000000000000000000000000000000000000000000014e66318c6318c6318c6" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000002"

// settlementV2Hex is the protocol_version 2 commitment the Settlement
// decoder's own test pins: versions 2, 1, 1, submittedAtHeight 0,
// feeTotal 300, an empty proofData.
var settlementV2Hex = "0002" + "0001" + "0001" + "00000001" + "0000000000000064" +
	"0000000000000000" + "0000000000000005" +
	strings.Repeat("01", 32) + strings.Repeat("02", 32) +
	strings.Repeat("04", 32) + strings.Repeat("06", 32) + strings.Repeat("07", 32) +
	"00" + "eeee" + strings.Repeat("00", 18) + "0000000000000000" +
	settlementAssetFlowHex + strings.Repeat("00", 30) + "012c" + "00000000"

// settlementCommitment is the commitment settlementV2Hex encodes.
func settlementCommitment() BatchCommitment {
	var executor types.Address
	executor[0], executor[1] = 0xee, 0xee
	return BatchCommitment{
		Versions:          Versions{ProtocolVersion: 2, OutboxVersion: 1, DAModeVersion: 1},
		DomainID:          1,
		BatchID:           100,
		FirstInputSeq:     0,
		LastInputSeq:      5,
		PreStateRoot:      fillHash(0x01),
		PostStateRoot:     fillHash(0x02),
		ReceiptRoot:       fillHash(0x04),
		OutboxRoot:        fillHash(0x06),
		DAHash:            fillHash(0x07),
		DAMode:            0,
		ExecutorID:        executor,
		SubmittedAtHeight: 0,
		AssetFlowSummary:  sampleAssetFlowSummary(),
		FeeTotal:          U256{30: 0x01, 31: 0x2c},
	}
}

func TestBatchCommitmentMatchesSettlement(t *testing.T) {
	want, err := hex.DecodeString(settlementV2Hex)
	if err != nil {
		t.Fatalf("settlementV2Hex: %v", err)
	}
	if len(want) != 455 {
		t.Fatalf("settlementV2Hex is %d bytes, want 455", len(want))
	}

	flow, err := sampleAssetFlowSummary().Encode()
	if err != nil {
		t.Fatalf("asset flow Encode: %v", err)
	}
	if hex.EncodeToString(flow) != settlementAssetFlowHex {
		t.Errorf("asset flow summary %x, want %s", flow, settlementAssetFlowHex)
	}

	c := settlementCommitment()
	got, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Encode:\n got  %x\n want %x", got, want)
	}

	dec, err := DecodeBatchCommitment(want)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if dec.FeeTotal != c.FeeTotal || dec.SubmittedAtHeight != c.SubmittedAtHeight ||
		dec.ExecutorID != c.ExecutorID || dec.Versions != c.Versions || dec.DAHash != c.DAHash ||
		dec.OutboxRoot != c.OutboxRoot || dec.ReceiptRoot != c.ReceiptRoot ||
		dec.PreStateRoot != c.PreStateRoot || dec.PostStateRoot != c.PostStateRoot ||
		dec.DomainID != c.DomainID || dec.BatchID != c.BatchID ||
		dec.FirstInputSeq != c.FirstInputSeq || dec.LastInputSeq != c.LastInputSeq ||
		dec.DAMode != c.DAMode || len(dec.AssetFlowSummary) != 2 {
		t.Errorf("Decode: got %+v, want %+v", dec, c)
	}
	again, err := dec.Encode()
	if err != nil || !bytes.Equal(again, want) {
		t.Errorf("re-encode: %x, %v", again, err)
	}

	full := append([]byte(nil), want...)
	for i := 419; i < 451; i++ {
		full[i] = 0xff
	}
	dec, err = DecodeBatchCommitment(full)
	if err != nil {
		t.Fatalf("Decode full-width feeTotal: %v", err)
	}
	var maxFee U256
	for i := range maxFee {
		maxFee[i] = 0xff
	}
	if dec.FeeTotal != maxFee {
		t.Errorf("feeTotal %x, want 32 bytes of 0xff", dec.FeeTotal)
	}
	again, err = dec.Encode()
	if err != nil || !bytes.Equal(again, full) {
		t.Errorf("full-width re-encode: %x, %v", again, err)
	}

	if ProtocolVersion != constants.SettlementProtocolVersion ||
		OutboxVersion != constants.SettlementOutboxVersion ||
		DAModeVersion != constants.SettlementDAModeVersion {
		t.Errorf("versions %d/%d/%d, Settlement %d/%d/%d", ProtocolVersion, OutboxVersion, DAModeVersion,
			constants.SettlementProtocolVersion, constants.SettlementOutboxVersion, constants.SettlementDAModeVersion)
	}
}

func TestBatchCommitmentTruncatedTail(t *testing.T) {
	b, err := hex.DecodeString(settlementV2Hex)
	if err != nil {
		t.Fatalf("settlementV2Hex: %v", err)
	}
	for _, cut := range []int{1, 36} {
		if _, err := DecodeBatchCommitment(b[:len(b)-cut]); !errors.Is(err, ErrTruncated) {
			t.Errorf("cut %d: got %v, want ErrTruncated", cut, err)
		}
	}
}

func TestBatchCommitmentUnknownProtocolVersionReadsNoFurtherField(t *testing.T) {
	c := sampleCommitment()
	_ = c
	for _, v := range []uint16{1, 3} {
		w := &writer{}
		w.u16(v)
		w.raw([]byte{0xFF, 0xFF}) // truncated remainder: proves nothing else was parsed
		if _, err := DecodeBatchCommitment(w.buf); !errors.Is(err, ErrUnknownVersion) {
			t.Fatalf("protocol_version %d: got %v, want ErrUnknownVersion", v, err)
		}
	}
}

func TestBatchCommitmentEachVersionFieldMismatched(t *testing.T) {
	base := sampleCommitment()

	mutate := func(mutator func(*Versions)) BatchCommitment {
		c := base
		mutator(&c.Versions)
		return c
	}

	cases := []struct {
		name string
		c    BatchCommitment
	}{
		{"outbox_version", mutate(func(v *Versions) { v.OutboxVersion++ })},
		{"damode_version", mutate(func(v *Versions) { v.DAModeVersion++ })},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := encodeVersionsRaw(tc.c.Versions)
			if _, err := DecodeBatchCommitment(b); !errors.Is(err, ErrUnknownVersion) {
				t.Fatalf("got %v, want ErrUnknownVersion", err)
			}
		})
	}
}

func TestBatchCommitmentEncodeRejectsVersionMismatch(t *testing.T) {
	base := sampleCommitment()

	mutate := func(mutator func(*Versions)) BatchCommitment {
		c := base
		mutator(&c.Versions)
		return c
	}

	cases := []struct {
		name string
		c    BatchCommitment
	}{
		{"protocol_version", mutate(func(v *Versions) { v.ProtocolVersion++ })},
		{"outbox_version", mutate(func(v *Versions) { v.OutboxVersion++ })},
		{"damode_version", mutate(func(v *Versions) { v.DAModeVersion++ })},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.c.Encode(); !errors.Is(err, ErrUnknownVersion) {
				t.Fatalf("got %v, want ErrUnknownVersion", err)
			}
		})
	}
}

// encodeVersionsRaw encodes only the three version fields, so a mismatch on any but the first
// is exercised without needing the rest of the commitment to be well-formed.
func encodeVersionsRaw(v Versions) []byte {
	w := &writer{}
	w.u16(v.ProtocolVersion)
	w.u16(v.OutboxVersion)
	w.u16(v.DAModeVersion)
	return w.buf
}

func TestBatchCommitmentNonEmptyProofData(t *testing.T) {
	c := sampleCommitment()
	c.ProofData = []byte{0x01}
	if _, err := c.Encode(); !errors.Is(err, ErrNonEmptyProofData) {
		t.Fatalf("Encode: got %v, want ErrNonEmptyProofData", err)
	}

	good := sampleCommitment()
	b, err := good.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b[:len(b)-4], 0, 0, 0, 1, 0xAA) // rewrite the zero-length proofData as one byte
	if _, err := DecodeBatchCommitment(b); !errors.Is(err, ErrNonEmptyProofData) {
		t.Fatalf("Decode: got %v, want ErrNonEmptyProofData", err)
	}
}

func TestBatchCommitmentTrailingBytes(t *testing.T) {
	c := sampleCommitment()
	b, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	b = append(b, 0x00)
	if _, err := DecodeBatchCommitment(b); !errors.Is(err, ErrTrailingBytes) {
		t.Fatalf("got %v, want ErrTrailingBytes", err)
	}
}

// TestWidestBatchCommitmentFitsOnChain pins the widest encoding Encode
// accepts to 1,799 bytes, far under the on-chain commitment cap. The
// other bounds on the length are pinned by
// TestBatchCommitmentNonEmptyProofData and TestAssetFlowSummaryOverCap.
func TestWidestBatchCommitmentFitsOnChain(t *testing.T) {
	var full U256
	for i := range full {
		full[i] = 0xff
	}
	c := sampleCommitment()
	c.AssetFlowSummary = nil
	for i := 0; i < MaxAssetsPerBatch; i++ {
		var a AssetID
		a[31] = byte(i + 1)
		c.AssetFlowSummary = append(c.AssetFlowSummary, AssetFlowEntry{Asset: a, DepositCredit: full, WithdrawalDebit: full})
	}
	c.FeeTotal = full
	b, err := c.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(b) != 1799 {
		t.Fatalf("widest encoding = %d bytes, want 1799", len(b))
	}
	if len(b) > constants.MaxOnChainCommitmentSize {
		t.Fatalf("widest encoding = %d bytes, above the %d byte on-chain cap", len(b), constants.MaxOnChainCommitmentSize)
	}
}
