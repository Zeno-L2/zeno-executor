package codec

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/zenon-network/go-zenon/common/trie"
)

// WitnessEntry is one SMT witness in a DA bundle record: an inclusion
// proof for a read or written present key, or a non-inclusion proof
// for an absent observation.
type WitnessEntry struct {
	DerivedKey trie.Path
	// Value is the observed leaf value in the state value form: nil
	// means absent (the EMPTY sentinel), a non-nil zero-length slice
	// means present-empty.
	Value []byte
	Proof []byte
}

// BundleInputRecord is one input's entry in the canonical DA bundle.
type BundleInputRecord struct {
	GlobalInputIndex uint64
	InputData        []byte
	Witnesses        []WitnessEntry
	ExecutionResult  []byte
	// ChunkData is encoded, as a trailing Bytes field, only for a record
	// whose InputData names input_kind 8: the chunked input's assembled
	// payload, exactly total_size bytes. It MUST be nil for every other
	// kind.
	ChunkData []byte
}

// HasChunkData reports whether a bundle record whose input data is
// inputData carries ChunkData: input_kind 8 only.
func HasChunkData(inputData []byte) bool {
	return len(inputData) > 0 && inputData[0] == byte(ChunkedInputFinalize)
}

// chunkedTotalSize returns the total_size of a kind-8 record's input
// data, decoded under cfg.
func chunkedTotalSize(inputData []byte, cfg RuntimeConfig) (uint64, error) {
	in, err := DecodeInput(inputData, cfg)
	if err != nil {
		return 0, err
	}
	return in.Args.(ChunkedInputFinalizeArgs).TotalSize, nil
}

func encodeBundleInputRecordBody(w *writer, rec BundleInputRecord, cfg RuntimeConfig) error {
	for i := 1; i < len(rec.Witnesses); i++ {
		switch bytes.Compare(rec.Witnesses[i].DerivedKey[:], rec.Witnesses[i-1].DerivedKey[:]) {
		case 0:
			return ErrDuplicateKey
		case -1:
			return ErrNotSorted
		}
	}

	w.u64(rec.GlobalInputIndex)
	w.bytes(rec.InputData)
	w.u32(uint32(len(rec.Witnesses)))
	for _, we := range rec.Witnesses {
		w.path(we.DerivedKey)
		if err := writeStateValue(w, we.Value, cfg); err != nil {
			return err
		}
		w.bytes(we.Proof)
	}
	w.bytes(rec.ExecutionResult)

	has := HasChunkData(rec.InputData)
	if rec.ChunkData != nil && !has {
		return ErrInvalidKind
	}
	if has {
		total, err := chunkedTotalSize(rec.InputData, cfg)
		if err != nil {
			return err
		}
		if uint64(len(rec.ChunkData)) != total {
			return ErrChunkDataSize
		}
		w.bytes(rec.ChunkData)
	}
	return nil
}

// minWitnessEntryEncodedSize is the smallest possible encoded WitnessEntry: derivedKey(32) +
// value length(4) + proof length(4).
const minWitnessEntryEncodedSize = 32 + 4 + 4

// bundleBounds are the length bounds a bundle decode applies to a
// record's inputData and executionResult before it allocates them.
type bundleBounds struct {
	inputData       uint32
	executionResult uint32
}

// unboundedBundle applies no bound to either field.
var unboundedBundle = bundleBounds{inputData: ^uint32(0), executionResult: ^uint32(0)}

// boundedBytes reads a length-prefixed byte string like r.bytes, and
// rejects a length above max before it allocates. The error names what
// the field is and bound, the limit it exceeds.
func (r *reader) boundedBytes(max uint32, what, bound string) ([]byte, error) {
	if max != ^uint32(0) && r.remaining() >= 4 {
		if l := binary.BigEndian.Uint32(r.buf[r.pos:]); l > max {
			return nil, fmt.Errorf("%s is %d bytes, longer than %s (%d bytes): %w", what, l, bound, max, ErrLimitExceeded)
		}
	}
	return r.bytes(max)
}

func decodeBundleInputRecordBody(r *reader, cfg RuntimeConfig, bounds bundleBounds) (BundleInputRecord, error) {
	var rec BundleInputRecord
	var err error

	if rec.GlobalInputIndex, err = r.u64(); err != nil {
		return rec, err
	}
	if rec.InputData, err = r.boundedBytes(bounds.inputData, "input data", "the longest canonical input"); err != nil {
		return rec, err
	}

	count, err := r.count(minWitnessEntryEncodedSize)
	if err != nil {
		return rec, err
	}
	witnesses := make([]WitnessEntry, 0, count)
	for i := uint32(0); i < count; i++ {
		key, err := r.path()
		if err != nil {
			return rec, err
		}
		value, err := readStateValue(r, cfg)
		if err != nil {
			return rec, err
		}
		proof, err := r.bytes(^uint32(0))
		if err != nil {
			return rec, err
		}
		if i > 0 {
			switch bytes.Compare(key[:], witnesses[i-1].DerivedKey[:]) {
			case 0:
				return rec, ErrDuplicateKey
			case -1:
				return rec, ErrNotSorted
			}
		}
		witnesses = append(witnesses, WitnessEntry{DerivedKey: key, Value: value, Proof: proof})
	}
	rec.Witnesses = witnesses

	if rec.ExecutionResult, err = r.boundedBytes(bounds.executionResult, "execution result", "max_execution_result"); err != nil {
		return rec, err
	}

	if HasChunkData(rec.InputData) {
		if rec.ChunkData, err = r.boundedBytes(cfg.MaxChunkedPayload, "chunk data", "max_chunked_payload"); err != nil {
			return rec, err
		}
		total, err := chunkedTotalSize(rec.InputData, cfg)
		if err != nil {
			return rec, err
		}
		if uint64(len(rec.ChunkData)) != total {
			return rec, ErrChunkDataSize
		}
	}
	return rec, nil
}

// EncodeBundle returns the canonical DA bundle encoding: the
// concatenation, with no separators and no outer framing, of each
// record's encoding in the given slice order. Records MUST be strictly
// ascending by GlobalInputIndex with no duplicates.
func EncodeBundle(records []BundleInputRecord, cfg RuntimeConfig) ([]byte, error) {
	for i := 1; i < len(records); i++ {
		if records[i].GlobalInputIndex == records[i-1].GlobalInputIndex {
			return nil, fmt.Errorf("codec: encode bundle: %w", ErrDuplicateKey)
		}
		if records[i].GlobalInputIndex < records[i-1].GlobalInputIndex {
			return nil, fmt.Errorf("codec: encode bundle: %w", ErrNotSorted)
		}
	}

	w := &writer{}
	for _, rec := range records {
		if err := encodeBundleInputRecordBody(w, rec, cfg); err != nil {
			return nil, fmt.Errorf("codec: encode bundle: %w", err)
		}
	}
	return w.buf, nil
}

// DecodeBundle decodes a canonical DA bundle. It reads self-delimiting records until the
// buffer is exhausted; a partial trailing record is ErrTruncated.
func DecodeBundle(b []byte, cfg RuntimeConfig) ([]BundleInputRecord, error) {
	return decodeBundle(b, cfg, unboundedBundle)
}

// DecodeBundleBounded is DecodeBundle, and it also rejects a record whose
// inputData is longer than maxInputData bytes or whose executionResult is
// longer than maxExecutionResult bytes with ErrLimitExceeded, before it
// allocates either.
func DecodeBundleBounded(b []byte, cfg RuntimeConfig, maxInputData, maxExecutionResult uint32) ([]BundleInputRecord, error) {
	return decodeBundle(b, cfg, bundleBounds{inputData: maxInputData, executionResult: maxExecutionResult})
}

func decodeBundle(b []byte, cfg RuntimeConfig, bounds bundleBounds) ([]BundleInputRecord, error) {
	r := newReader(b)
	var records []BundleInputRecord

	for r.remaining() > 0 {
		rec, err := decodeBundleInputRecordBody(r, cfg, bounds)
		if err != nil {
			return nil, fmt.Errorf("codec: decode bundle: %w", err)
		}
		if len(records) > 0 {
			prev := records[len(records)-1].GlobalInputIndex
			if rec.GlobalInputIndex == prev {
				return nil, fmt.Errorf("codec: decode bundle: %w", ErrDuplicateKey)
			}
			if rec.GlobalInputIndex < prev {
				return nil, fmt.Errorf("codec: decode bundle: %w", ErrNotSorted)
			}
		}
		records = append(records, rec)
	}
	return records, nil
}
