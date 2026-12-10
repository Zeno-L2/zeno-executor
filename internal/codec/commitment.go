package codec

import (
	"fmt"

	"github.com/zenon-network/go-zenon/common/types"
)

// Versions is the three version fields a batch commitment carries
// first, in wire order. No constructor: every field is the package
// constant of its name; tests set fields directly to exercise
// mismatches.
type Versions struct {
	ProtocolVersion uint16
	OutboxVersion   uint16
	DAModeVersion   uint16
}

// BatchCommitment is the on-chain-committed summary of one batch at
// protocol_version 2.
type BatchCommitment struct {
	Versions          Versions
	DomainID          uint32
	BatchID           uint64
	FirstInputSeq     uint64
	LastInputSeq      uint64
	PreStateRoot      types.Hash
	PostStateRoot     types.Hash
	ReceiptRoot       types.Hash
	OutboxRoot        types.Hash
	DAHash            types.Hash
	DAMode            uint8
	ExecutorID        types.Address
	SubmittedAtHeight uint64
	AssetFlowSummary  AssetFlowSummary
	// FeeTotal is the sum of the fee fields of the batch's input
	// records.
	FeeTotal  U256
	ProofData []byte
}

// Encode returns the canonical encoding of c. ProofData must be the
// zero-length encoding; a non-empty ProofData is rejected with
// ErrNonEmptyProofData. Each of the three Versions fields must equal
// its package constant, checked in wire order, first mismatch wins,
// so Encode never emits bytes DecodeBatchCommitment would reject.
// DAMode must be DAModeBestEffort and SubmittedAtHeight 0, the only
// values Settlement accepts (ErrInvalidDAMode,
// ErrNonZeroSubmittedAtHeight otherwise).
func (c BatchCommitment) Encode() ([]byte, error) {
	versionFields := []struct {
		want uint16
		got  uint16
	}{
		{ProtocolVersion, c.Versions.ProtocolVersion},
		{OutboxVersion, c.Versions.OutboxVersion},
		{DAModeVersion, c.Versions.DAModeVersion},
	}
	for _, field := range versionFields {
		if field.got != field.want {
			return nil, fmt.Errorf("codec: encode batch commitment: %w", ErrUnknownVersion)
		}
	}

	if c.DAMode != DAModeBestEffort {
		return nil, fmt.Errorf("codec: encode batch commitment: DAMode %d: %w", c.DAMode, ErrInvalidDAMode)
	}
	if c.SubmittedAtHeight != 0 {
		return nil, fmt.Errorf("codec: encode batch commitment: SubmittedAtHeight %d: %w", c.SubmittedAtHeight, ErrNonZeroSubmittedAtHeight)
	}

	if len(c.ProofData) != 0 {
		return nil, fmt.Errorf("codec: encode batch commitment: %w", ErrNonEmptyProofData)
	}

	w := &writer{}
	if err := writeBatchCommitment(w, c); err != nil {
		return nil, err
	}
	return w.buf, nil
}

// writeBatchCommitment writes c's fields in wire order. It checks only
// the asset flow summary, through encodeAssetFlowSummaryBody; the
// version, DAMode, submittedAtHeight and proofData checks are Encode's.
func writeBatchCommitment(w *writer, c BatchCommitment) error {
	w.u16(c.Versions.ProtocolVersion)
	w.u16(c.Versions.OutboxVersion)
	w.u16(c.Versions.DAModeVersion)
	w.u32(c.DomainID)
	w.u64(c.BatchID)
	w.u64(c.FirstInputSeq)
	w.u64(c.LastInputSeq)
	w.hash(c.PreStateRoot)
	w.hash(c.PostStateRoot)
	w.hash(c.ReceiptRoot)
	w.hash(c.OutboxRoot)
	w.hash(c.DAHash)
	w.u8(c.DAMode)
	w.address(c.ExecutorID)
	w.u64(c.SubmittedAtHeight)
	if err := encodeAssetFlowSummaryBody(w, c.AssetFlowSummary); err != nil {
		return fmt.Errorf("codec: encode batch commitment: %w", err)
	}
	w.u256(c.FeeTotal)
	w.bytes(c.ProofData)
	return nil
}

// DecodeBatchCommitment decodes a canonical BatchCommitment.
// protocol_version is read and checked first, before any other byte is
// interpreted; outbox_version and damode_version are then checked in
// turn, rejecting a mismatch with ErrUnknownVersion before the body is
// read. feeTotal is any 256-bit value.
// proofData must be the zero-length encoding (ErrNonEmptyProofData
// otherwise), and trailing bytes after it are rejected. DAMode must be
// DAModeBestEffort and SubmittedAtHeight 0, the only values Settlement
// accepts (ErrInvalidDAMode, ErrNonZeroSubmittedAtHeight otherwise).
func DecodeBatchCommitment(b []byte) (BatchCommitment, error) {
	r := newReader(b)
	var c BatchCommitment

	expected := []struct {
		want uint16
		dst  *uint16
	}{
		{ProtocolVersion, &c.Versions.ProtocolVersion},
		{OutboxVersion, &c.Versions.OutboxVersion},
		{DAModeVersion, &c.Versions.DAModeVersion},
	}
	for _, field := range expected {
		v, err := r.u16()
		if err != nil {
			return c, fmt.Errorf("codec: decode batch commitment: %w", err)
		}
		if v != field.want {
			return c, fmt.Errorf("codec: decode batch commitment: %w", ErrUnknownVersion)
		}
		*field.dst = v
	}

	var err error
	if c.DomainID, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.BatchID, err = r.u64(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.FirstInputSeq, err = r.u64(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.LastInputSeq, err = r.u64(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.PreStateRoot, err = r.hash(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.PostStateRoot, err = r.hash(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.ReceiptRoot, err = r.hash(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.OutboxRoot, err = r.hash(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.DAHash, err = r.hash(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.DAMode, err = r.u8(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.DAMode != DAModeBestEffort {
		return c, fmt.Errorf("codec: decode batch commitment: DAMode %d: %w", c.DAMode, ErrInvalidDAMode)
	}
	if c.ExecutorID, err = r.address(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.SubmittedAtHeight, err = r.u64(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if c.SubmittedAtHeight != 0 {
		return c, fmt.Errorf("codec: decode batch commitment: SubmittedAtHeight %d: %w", c.SubmittedAtHeight, ErrNonZeroSubmittedAtHeight)
	}

	afs, err := decodeAssetFlowSummaryBody(r)
	if err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	c.AssetFlowSummary = afs

	if c.FeeTotal, err = r.u256(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}

	proofData, err := r.bytes(^uint32(0))
	if err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	if len(proofData) != 0 {
		return c, fmt.Errorf("codec: decode batch commitment: %w", ErrNonEmptyProofData)
	}
	c.ProofData = proofData

	if err := r.end(); err != nil {
		return c, fmt.Errorf("codec: decode batch commitment: %w", err)
	}
	return c, nil
}
