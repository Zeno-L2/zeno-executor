package codec

import (
	"crypto/sha256"
	"fmt"

	"github.com/zenon-network/go-zenon/common/types"
)

// PublicOutputs is what a validity proof commits to for one batch
// (SPEC §D.3). Settlement rebuilds it from the batch commitment and its
// own state and hashes the encoding as CommittedValuesDigest does.
type PublicOutputs struct {
	DomainID             uint32
	BatchID              uint64
	FirstInputSeq        uint64
	LastInputSeq         uint64
	PreStateRoot         types.Hash
	PostStateRoot        types.Hash
	InputChainValueAfter types.Hash
	OutboxRoot           types.Hash
	ReceiptRoot          types.Hash
	Submitter            types.Address
	FeeTotal             U256
	AssetFlowSummary     AssetFlowSummary
}

// Encode returns the canonical encoding of p: PublicOutputsVersion,
// then the fields in struct order, the asset flow summary last. The
// only check is the summary's, through encodeAssetFlowSummaryBody; no
// other field is bounded.
func (p PublicOutputs) Encode() ([]byte, error) {
	w := &writer{}
	w.u16(PublicOutputsVersion)
	w.u32(p.DomainID)
	w.u64(p.BatchID)
	w.u64(p.FirstInputSeq)
	w.u64(p.LastInputSeq)
	w.hash(p.PreStateRoot)
	w.hash(p.PostStateRoot)
	w.hash(p.InputChainValueAfter)
	w.hash(p.OutboxRoot)
	w.hash(p.ReceiptRoot)
	w.address(p.Submitter)
	w.u256(p.FeeTotal)
	if err := encodeAssetFlowSummaryBody(w, p.AssetFlowSummary); err != nil {
		return nil, fmt.Errorf("codec: encode public outputs: %w", err)
	}
	return w.buf, nil
}

// DecodePublicOutputs decodes canonical PublicOutputs. The version is
// read and checked first, before any other byte is interpreted
// (ErrUnknownVersion on mismatch). Trailing bytes after the asset flow
// summary are rejected.
func DecodePublicOutputs(b []byte) (PublicOutputs, error) {
	r := newReader(b)
	var p PublicOutputs

	v, err := r.u16()
	if err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if v != PublicOutputsVersion {
		return p, fmt.Errorf("codec: decode public outputs: %w", ErrUnknownVersion)
	}

	if p.DomainID, err = r.u32(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.BatchID, err = r.u64(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.FirstInputSeq, err = r.u64(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.LastInputSeq, err = r.u64(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.PreStateRoot, err = r.hash(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.PostStateRoot, err = r.hash(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.InputChainValueAfter, err = r.hash(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.OutboxRoot, err = r.hash(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.ReceiptRoot, err = r.hash(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.Submitter, err = r.address(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	if p.FeeTotal, err = r.u256(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}

	afs, err := decodeAssetFlowSummaryBody(r)
	if err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	p.AssetFlowSummary = afs

	if err := r.end(); err != nil {
		return p, fmt.Errorf("codec: decode public outputs: %w", err)
	}
	return p, nil
}

// CommittedValuesDigest returns the SHA-256 of the encoded public
// outputs with the top three bits of byte 0 cleared, as SP1 does for
// its committed values digest, so the value fits one BN254 scalar
// field element.
func CommittedValuesDigest(publicOutputs []byte) [32]byte {
	d := sha256.Sum256(publicOutputs)
	d[0] &= 0x1f
	return d
}
