package codec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/zenon-network/go-zenon/common/trie"
	"github.com/zenon-network/go-zenon/common/types"
)

// WitnessForm is what a WitnessEntry carries of its key's value in
// the input's pre-state.
type WitnessForm uint8

const (
	// WitnessAbsent is a key absent from the pre-state. The entry
	// carries no value, and its proof is an absence proof.
	WitnessAbsent WitnessForm = 0
	// WitnessValue carries the value: the runtime read the key itself,
	// or a storage_read of the key paid its value charge in the input.
	WitnessValue WitnessForm = 1
	// WitnessLengthAndHash carries the value's length and SHA3-256
	// hash. Every other present key takes it.
	WitnessLengthAndHash WitnessForm = 2
)

// WitnessFormOf returns the form of a key's witness entry: absent when
// the key is absent from the input's pre-state, the value when the
// input read the key, and its length and hash otherwise.
func WitnessFormOf(present, read bool) WitnessForm {
	switch {
	case !present:
		return WitnessAbsent
	case read:
		return WitnessValue
	default:
		return WitnessLengthAndHash
	}
}

// WitnessEntry is one SMT witness in a DA bundle record: a proof of a
// key against the input's pre-state, with the key's value in the form
// Form names.
type WitnessEntry struct {
	DerivedKey trie.Path
	Form       WitnessForm
	// Value is the key's value, for WitnessValue only. A decoded
	// zero-length value is non-nil (present-empty).
	Value []byte
	// ValueLen and ValueHash are the value's length and SHA3-256
	// hash, for WitnessLengthAndHash only.
	ValueLen  uint32
	ValueHash types.Hash
	// Proof is at most MaxStateProofBytes long; the codec carries it
	// and does not parse it.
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
		w.u8(uint8(we.Form))
		switch we.Form {
		case WitnessAbsent:
		case WitnessValue:
			if len(we.Value) > int(cfg.MaxStateValueSize) {
				return ErrReservedLength
			}
			w.bytes(we.Value)
		case WitnessLengthAndHash:
			if we.ValueLen > cfg.MaxStateValueSize {
				return ErrReservedLength
			}
			w.u32(we.ValueLen)
			w.hash(we.ValueHash)
		default:
			return fmt.Errorf("witness form %d: %w", we.Form, ErrInvalidWitnessForm)
		}
		if len(we.Proof) > MaxStateProofBytes {
			return ErrLimitExceeded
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
// form(1) + proof length(4).
const minWitnessEntryEncodedSize = 32 + 1 + 4

// bundleBounds are the length bounds a bundle decode applies to a
// record's inputData and executionResult before it allocates them.
type bundleBounds struct {
	inputData       uint32
	executionResult uint32
	// witnessValues bounds the total bytes of a record's form 1
	// witness values.
	witnessValues uint64
	// witnessCount bounds the number of a record's witness entries.
	witnessCount uint64
	// records bounds the number of records in a bundle.
	records int
}

// unboundedBundle applies no bound to any field.
var unboundedBundle = bundleBounds{inputData: ^uint32(0), executionResult: ^uint32(0), witnessValues: ^uint64(0), witnessCount: ^uint64(0), records: math.MaxInt}

// maxWitnessValueBytes is the most bytes a record's form 1 values can
// hold under cfg: what max_input_gas pays storage_read for, plus the
// leaves the runtime reads itself, including up to
// max_outbox_per_execution + 1 custody balances of 32 bytes each. It
// saturates at the uint64 maximum.
func maxWitnessValueBytes(cfg RuntimeConfig) uint64 {
	perGas := cfg.MaxInputGas / StorageReadGasPer32Bytes
	fixed := uint64(RuntimeReadValueBytes) + 32*(uint64(cfg.MaxOutboxPerExecution)+1)
	if perGas > (^uint64(0)-fixed)/32 {
		return ^uint64(0)
	}
	return 32*perGas + fixed
}

// minExecutionResultFixedBytes is the encoded size of an
// ExecutionResult with no state diff entry, event, outbox message or
// return data: version(2), input index(8), four list counts or
// lengths(4 each) and claimed deposit(32). Roots, when present, only
// add to it.
const minExecutionResultFixedBytes = 2 + 8 + 4 + 4 + 4 + 4 + 32

// maxWitnessCount is the most witness entries a record can hold under
// cfg: one per key max_input_gas pays WitnessKeyGas for, plus the keys
// the runtime reads itself (which an input with less gas than
// WitnessKeyGas, such as a deploy, does not pay for), plus the most
// StateDiff entries max_execution_result can hold. The terms overlap
// for a key that is paid, read and written, so the sum never falls
// below an honest record. The WASM runtime also reads up to
// max_outbox_per_execution + 1 custody leaves, one per asset of the
// contract's withdrawals and burns plus the deposit asset, and pays no
// witness charge for them.
func maxWitnessCount(cfg RuntimeConfig) uint64 {
	count := cfg.MaxInputGas/WitnessKeyGas + RuntimeReadKeys + uint64(cfg.MaxOutboxPerExecution) + 1
	if cfg.MaxExecutionResult > minExecutionResultFixedBytes {
		count += uint64(cfg.MaxExecutionResult-minExecutionResultFixedBytes) / minDerivedStateDiffEncodedSize
	}
	return count
}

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
	if uint64(count) > bounds.witnessCount {
		return rec, fmt.Errorf("record has %d witnesses, more than the input's gas and result size allow (%d): %w", count, bounds.witnessCount, ErrLimitExceeded)
	}
	witnesses := make([]WitnessEntry, 0, count)
	var valueTotal uint64
	for i := uint32(0); i < count; i++ {
		key, err := r.path()
		if err != nil {
			return rec, err
		}
		entry := WitnessEntry{DerivedKey: key}
		form, err := r.u8()
		if err != nil {
			return rec, err
		}
		entry.Form = WitnessForm(form)
		switch entry.Form {
		case WitnessAbsent:
		case WitnessValue:
			if r.remaining() >= 4 {
				l := binary.BigEndian.Uint32(r.buf[r.pos:])
				if l > cfg.MaxStateValueSize {
					return rec, ErrReservedLength
				}
				if total := valueTotal + uint64(l); total > bounds.witnessValues {
					return rec, fmt.Errorf("witness values are at least %d bytes, more than the input's gas can pay for (%d bytes): %w", total, bounds.witnessValues, ErrLimitExceeded)
				}
			}
			if entry.Value, err = r.bytes(cfg.MaxStateValueSize); err != nil {
				return rec, err
			}
			valueTotal += uint64(len(entry.Value))
		case WitnessLengthAndHash:
			if entry.ValueLen, err = r.u32(); err != nil {
				return rec, err
			}
			if entry.ValueLen > cfg.MaxStateValueSize {
				return rec, ErrReservedLength
			}
			if entry.ValueHash, err = r.hash(); err != nil {
				return rec, err
			}
		default:
			return rec, fmt.Errorf("witness form %d: %w", form, ErrInvalidWitnessForm)
		}
		proof, err := r.boundedBytes(MaxStateProofBytes, "witness proof", "the longest state proof")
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
		entry.Proof = proof
		witnesses = append(witnesses, entry)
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

// BundleRecordSize returns the length of rec's encoding in a bundle:
// the bytes EncodeBundle writes for rec. It does not check rec.
func BundleRecordSize(rec BundleInputRecord) uint64 {
	n := 8 + 4 + uint64(len(rec.InputData)) + 4
	for _, w := range rec.Witnesses {
		n += 32 + 1 + 4 + uint64(len(w.Proof))
		switch w.Form {
		case WitnessValue:
			n += 4 + uint64(len(w.Value))
		case WitnessLengthAndHash:
			n += 4 + 32
		}
	}
	n += 4 + uint64(len(rec.ExecutionResult))
	if HasChunkData(rec.InputData) {
		n += 4 + uint64(len(rec.ChunkData))
	}
	return n
}

// DecodeBundle decodes a canonical DA bundle. It reads self-delimiting records until the
// buffer is exhausted; a partial trailing record is ErrTruncated. A
// witness proof longer than MaxStateProofBytes is ErrLimitExceeded.
func DecodeBundle(b []byte, cfg RuntimeConfig) ([]BundleInputRecord, error) {
	return decodeBundle(b, cfg, unboundedBundle)
}

// DecodeBundleBounded is DecodeBundle, and it also rejects a record whose
// inputData is longer than maxInputData bytes or whose executionResult is
// longer than maxExecutionResult bytes with ErrLimitExceeded, before it
// allocates either. It also rejects a record whose form 1 witness values
// total more than 32 × floor(max_input_gas / 10) + RuntimeReadValueBytes
// + 32 × (max_outbox_per_execution + 1) bytes, before it allocates the
// value that passes the total. It also rejects a record with more
// witness entries than maxWitnessCount(cfg), before it allocates them.
// It also rejects a bundle of more than MaxBatchInputs records before
// it decodes the record past that count.
func DecodeBundleBounded(b []byte, cfg RuntimeConfig, maxInputData, maxExecutionResult uint32) ([]BundleInputRecord, error) {
	return decodeBundle(b, cfg, bundleBounds{inputData: maxInputData, executionResult: maxExecutionResult, witnessValues: maxWitnessValueBytes(cfg), witnessCount: maxWitnessCount(cfg), records: MaxBatchInputs})
}

func decodeBundle(b []byte, cfg RuntimeConfig, bounds bundleBounds) ([]BundleInputRecord, error) {
	r := newReader(b)
	var records []BundleInputRecord

	for r.remaining() > 0 {
		if len(records) == bounds.records {
			return nil, fmt.Errorf("codec: decode bundle: more than %d records: %w", bounds.records, ErrLimitExceeded)
		}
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
