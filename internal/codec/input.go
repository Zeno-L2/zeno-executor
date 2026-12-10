package codec

import (
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
)

// InputKind is the input type ordinal. Ordinals are fixed and MUST NOT
// be reused.
type InputKind uint8

const (
	CallL2  InputKind = 0
	Deposit InputKind = 1
	// Kinds 2 to 6 are reserved: no input decodes to them, and they
	// are never reused.
	BuyStorage           InputKind = 7
	ChunkedInputFinalize InputKind = 8
)

// InputArgs is the kind-specific tail of a canonical input encoding.
type InputArgs interface {
	// Kind returns the input_kind ordinal this tail encodes as.
	Kind() InputKind
}

// CallL2Args is the input_kind = 0 tail: a call into target_contract carrying an optional
// deposit and an application payload.
type CallL2Args struct {
	TargetContract types.Hash
	PlasmaLimit    uint64
	DepositAsset   AssetID
	DepositAmount  U256
	Payload        []byte
}

// Kind returns CallL2.
func (CallL2Args) Kind() InputKind { return CallL2 }

// DepositArgs is the input_kind = 1 tail: value delivered to target_contract with no
// application payload.
type DepositArgs struct {
	TargetContract types.Hash
	PlasmaLimit    uint64
	DepositAsset   AssetID
	DepositAmount  U256
}

// Kind returns Deposit.
func (DepositArgs) Kind() InputKind { return Deposit }

// BuyStorageArgs is the input_kind = 7 tail: bytes of additional
// storage quota purchased for contract_id. bytes is non-zero.
type BuyStorageArgs struct {
	ContractID types.Hash
	Bytes      uint64
}

// Kind returns BuyStorage.
func (BuyStorageArgs) Kind() InputKind { return BuyStorage }

// ChunkedInputFinalizeArgs is the input_kind = 8 tail, which Settlement
// copies from the chunked-input record the finalize consumed. The
// payload is committed by PayloadHash, not inlined. The tail ends with
// ChunksHash, the SHA3-256 of the concatenated chunk hashes.
type ChunkedInputFinalizeArgs struct {
	TargetContract types.Hash
	PlasmaLimit    uint64
	PayloadHash    types.Hash
	TotalSize      uint64
	ChunksHash     types.Hash
}

// Kind returns ChunkedInputFinalize.
func (ChunkedInputFinalizeArgs) Kind() InputKind { return ChunkedInputFinalize }

// Input is the canonical input encoding's source: input_kind:u8 ||
// source_hash:bytes32 || <kind-specific tail>. This is byte-identical
// to the inputHash preimage.
type Input struct {
	SourceAccountBlockHash types.Hash
	Args                   InputArgs
}

// Encode returns the canonical input encoding.
func (in Input) Encode(cfg RuntimeConfig) ([]byte, error) {
	if in.Args == nil {
		return nil, fmt.Errorf("codec: encode input: %w", ErrInvalidKind)
	}

	w := &writer{}
	w.u8(uint8(in.Args.Kind()))
	w.hash(in.SourceAccountBlockHash)

	switch args := in.Args.(type) {
	case CallL2Args:
		if err := args.DepositAsset.Validate(); err != nil {
			return nil, fmt.Errorf("codec: encode input: %w", err)
		}
		if len(args.Payload) > int(cfg.MaxCallPayload) {
			return nil, fmt.Errorf("codec: encode input: %w", ErrLimitExceeded)
		}
		w.hash(args.TargetContract)
		w.u64(args.PlasmaLimit)
		w.raw(args.DepositAsset[:])
		w.u256(args.DepositAmount)
		w.bytes(args.Payload)
	case DepositArgs:
		if err := args.DepositAsset.Validate(); err != nil {
			return nil, fmt.Errorf("codec: encode input: %w", err)
		}
		w.hash(args.TargetContract)
		w.u64(args.PlasmaLimit)
		w.raw(args.DepositAsset[:])
		w.u256(args.DepositAmount)
	case BuyStorageArgs:
		if args.Bytes == 0 {
			return nil, fmt.Errorf("codec: encode input: %w", ErrZeroStorageBytes)
		}
		w.hash(args.ContractID)
		w.u64(args.Bytes)
	case ChunkedInputFinalizeArgs:
		if args.TotalSize > uint64(cfg.MaxChunkedPayload) {
			return nil, fmt.Errorf("codec: encode input: %w", ErrLimitExceeded)
		}
		w.hash(args.TargetContract)
		w.u64(args.PlasmaLimit)
		w.hash(args.PayloadHash)
		w.u64(args.TotalSize)
		w.hash(args.ChunksHash)
	default:
		return nil, fmt.Errorf("codec: encode input: %w", ErrInvalidKind)
	}

	return w.buf, nil
}

// DecodeInput decodes a canonical Input encoding.
func DecodeInput(b []byte, cfg RuntimeConfig) (Input, error) {
	r := newReader(b)
	var in Input

	kindByte, err := r.u8()
	if err != nil {
		return in, fmt.Errorf("codec: decode input: %w", err)
	}
	if in.SourceAccountBlockHash, err = r.hash(); err != nil {
		return in, fmt.Errorf("codec: decode input: %w", err)
	}

	switch InputKind(kindByte) {
	case CallL2:
		target, err := r.hash()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		plasmaLimit, err := r.u64()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		asset, err := r.assetID()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		amount, err := r.u256()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		payload, err := r.bytes(cfg.MaxCallPayload)
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		in.Args = CallL2Args{TargetContract: target, PlasmaLimit: plasmaLimit, DepositAsset: asset, DepositAmount: amount, Payload: payload}
	case Deposit:
		target, err := r.hash()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		plasmaLimit, err := r.u64()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		asset, err := r.assetID()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		amount, err := r.u256()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		in.Args = DepositArgs{TargetContract: target, PlasmaLimit: plasmaLimit, DepositAsset: asset, DepositAmount: amount}
	case BuyStorage:
		contractID, err := r.hash()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		storageBytes, err := r.u64()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		if storageBytes == 0 {
			return in, fmt.Errorf("codec: decode input: %w", ErrZeroStorageBytes)
		}
		in.Args = BuyStorageArgs{ContractID: contractID, Bytes: storageBytes}
	case ChunkedInputFinalize:
		target, err := r.hash()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		plasmaLimit, err := r.u64()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		payloadHash, err := r.hash()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		totalSize, err := r.u64()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		chunksHash, err := r.hash()
		if err != nil {
			return in, fmt.Errorf("codec: decode input: %w", err)
		}
		if totalSize > uint64(cfg.MaxChunkedPayload) {
			return in, fmt.Errorf("codec: decode input: %w", ErrLimitExceeded)
		}
		in.Args = ChunkedInputFinalizeArgs{TargetContract: target, PlasmaLimit: plasmaLimit, PayloadHash: payloadHash, TotalSize: totalSize, ChunksHash: chunksHash}
	default:
		return in, fmt.Errorf("codec: decode input: %w", ErrInvalidKind)
	}

	if err := r.end(); err != nil {
		return in, fmt.Errorf("codec: decode input: %w", err)
	}
	return in, nil
}

// CanonicalInput returns the canonical input encoding for a raw
// payload: the payload itself when it decodes as one of the
// defined kinds (0, 1, 7 and 8), and the input_kind || source_account_block_hash prefix
// alone for any other kind, which defines no tail. This is the
// inputHash preimage and the bundle record's inputData.
//
// CanonicalInput reaches the prefix branch only through errors.Is(err, ErrInvalidKind), which
// DecodeInput can report only after it has already consumed the 1-byte kind and the 32-byte
// source hash; every other decode error is returned unchanged.
func CanonicalInput(payload []byte, cfg RuntimeConfig) ([]byte, error) {
	if _, err := DecodeInput(payload, cfg); err != nil {
		if errors.Is(err, ErrInvalidKind) {
			return payload[:33:33], nil
		}
		return nil, err
	}
	return payload, nil
}

// PayloadChunksHash returns the chunks_hash of a chunked input whose
// payload is payload: SHA3-256 over the concatenated SHA3-256 of each
// constants.MaxChunkData piece of payload, in order. The last piece
// holds the rest. It is the value Settlement stores from valid chunk
// sends.
func PayloadChunksHash(payload []byte) types.Hash {
	var hashes []byte
	for rest := payload; len(rest) > 0; {
		n := min(len(rest), int(constants.MaxChunkData))
		hashes = append(hashes, crypto.Hash(rest[:n])...)
		rest = rest[n:]
	}
	return hashOf(crypto.Hash(hashes))
}
