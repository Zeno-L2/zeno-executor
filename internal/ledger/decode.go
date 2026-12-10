package ledger

import (
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// ErrAssignmentFault marks a consistency fault in Settlement's
// assignment: an assignment that cannot be reconciled with the momentum
// content it names. Examples are a send that is not in the momentum
// content, a send whose method does not decode as an input method, and
// a send that names another domain.
var ErrAssignmentFault = errors.New("ledger: assignment consistency fault")

// ABI argument structs for the input methods and the chunked-input sends. The go-zenon ABI
// maps each argument to the field named by capitalising its first letter, so the field names
// are load-bearing.
type callL2Params struct {
	DomainId       uint32
	TargetContract types.Hash
	PlasmaLimit    uint64
	Payload        []byte
}

type depositParams struct {
	DomainId       uint32
	TargetContract types.Hash
	PlasmaLimit    uint64
}

type buyStorageParams struct {
	DomainId   uint32
	ContractId types.Hash
	Bytes      uint64
}

type finalizeParams struct {
	DomainId    uint32
	PayloadHash types.Hash
}

type startParams struct {
	DomainId       uint32
	TargetContract types.Hash
	PlasmaLimit    uint64
	PayloadHash    types.Hash
	TotalSize      uint64
	ChunkCount     uint32
}

type chunkParams struct {
	DomainId    uint32
	PayloadHash types.Hash
	ChunkIndex  uint32
	ChunkHash   types.Hash
	ChunkData   []byte
}

// DecodeAssignedInput builds the canonical input for one entry of Settlement's assignment:
// the send hashed sourceHash, found in dm's content, assigned globalInputIndex.
//
// Precondition, not checked: dm came through ipc.DecodeMomentum, so the momentum hash and
// every block hash are verified and no entry is nil. The hash check is what ties the send's
// ToAddress and BlockType, which this function does not inspect, to the momentum content.
//
// chunked holds, for a ChunkedInputFinalize, the sends AssignmentEntry.Chunked names, in that
// order, found in hash-checked momentum content; it is nil for every other method.
//
// It sets every InputContext field except Caps and MomentumInputOrdinal, which the Follower
// sets.
//
// Every error wraps ErrAssignmentFault, and the returned Input is then the zero value.
func DecodeAssignedInput(domainID uint32, dm *nom.DetailedMomentum, globalInputIndex uint64, sourceHash types.Hash, cfg codec.RuntimeConfig, chunked []*nom.AccountBlock) (Input, error) {
	fault := func(err error, format string, args ...any) (Input, error) {
		prefix := fmt.Sprintf("%%w: send %s at momentum %d (global index %d): ", sourceHash, dm.Momentum.Height, globalInputIndex)
		if err != nil {
			return Input{}, fmt.Errorf(prefix+format+": %w", append(append([]any{ErrAssignmentFault}, args...), err)...)
		}
		return Input{}, fmt.Errorf(prefix+format, append([]any{ErrAssignmentFault}, args...)...)
	}

	b, ok := findSend(dm, sourceHash)
	if !ok {
		return fault(nil, "not in momentum content")
	}
	method, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil {
		return fault(err, "method lookup")
	}

	var (
		paramDomain uint32
		args        codec.InputArgs
		fee         codec.U256
		sourceData  []byte
	)
	unpack := func(p any) error {
		return definition.ABISettlement.UnpackMethod(p, method.Name, b.Data)
	}

	if method.Name != definition.SettlementChunkedInputFinalizeMethodName && len(chunked) > 0 {
		return fault(nil, "calls %s but names chunk sends", method.Name)
	}

	switch method.Name {
	case definition.SettlementChunkedInputFinalizeMethodName:
		var p finalizeParams
		if err := unpack(&p); err != nil {
			return fault(err, "unpack %s", method.Name)
		}
		a, data, err := assembleChunked(b, p, chunked, cfg)
		if err != nil {
			return fault(err, "chunked input")
		}
		if fee, err = codec.U256FromBig(b.Amount); err != nil {
			return fault(err, "fee")
		}
		paramDomain = p.DomainId
		args = a
		sourceData = data
	default:
		d, a, f, ok, err := SendArgs(b)
		if err != nil {
			return fault(err, "decode")
		}
		if !ok {
			return fault(nil, "method %s is not an input method", method.Name)
		}
		paramDomain, args, fee = d, a, f
	}

	if paramDomain != domainID {
		return fault(nil, "names domain %d, not %d", paramDomain, domainID)
	}
	payload, err := codec.Input{SourceAccountBlockHash: sourceHash, Args: args}.Encode(cfg)
	if err != nil {
		return fault(err, "encode")
	}
	return Input{
		Payload: payload,
		Fee:     fee,
		Ctx: domain.InputContext{
			GlobalInputIndex: globalInputIndex,
			MomentumHeight:   dm.Momentum.Height,
			MomentumTime:     dm.Momentum.TimestampUnix,
			MomentumHash:     dm.Momentum.Hash,
			L1Sender:         b.Address,
			InputKind:        args.Kind(),
			UsedPlasma:       b.TotalPlasma,
			SourceData:       sourceData,
			RuntimeConfig:    cfg,
		},
	}, nil
}

// SendArgs decodes the send b as a CallL2, Deposit or BuyStorage call
// to Settlement. It returns the domain the call names, the input
// arguments it makes and its fee: the value a BuyStorage send pays,
// zero for the other two. ok is false, with a nil error, when b calls
// any other method. b must be hash-checked, so that its value and call
// data are the send's.
func SendArgs(b *nom.AccountBlock) (domainID uint32, args codec.InputArgs, fee codec.U256, ok bool, err error) {
	method, err := definition.ABISettlement.MethodById(b.Data)
	if err != nil {
		return 0, nil, codec.U256{}, false, nil
	}
	unpack := func(p any) error {
		return definition.ABISettlement.UnpackMethod(p, method.Name, b.Data)
	}
	switch method.Name {
	case definition.SettlementCallL2MethodName:
		var p callL2Params
		if err := unpack(&p); err != nil {
			return 0, nil, codec.U256{}, false, fmt.Errorf("unpack %s: %w", method.Name, err)
		}
		asset, amount, err := sendValue(b)
		if err != nil {
			return 0, nil, codec.U256{}, false, fmt.Errorf("deposit value: %w", err)
		}
		return p.DomainId, codec.CallL2Args{TargetContract: p.TargetContract, PlasmaLimit: p.PlasmaLimit, DepositAsset: asset, DepositAmount: amount, Payload: p.Payload}, codec.U256{}, true, nil
	case definition.SettlementDepositMethodName:
		var p depositParams
		if err := unpack(&p); err != nil {
			return 0, nil, codec.U256{}, false, fmt.Errorf("unpack %s: %w", method.Name, err)
		}
		asset, amount, err := sendValue(b)
		if err != nil {
			return 0, nil, codec.U256{}, false, fmt.Errorf("deposit value: %w", err)
		}
		return p.DomainId, codec.DepositArgs{TargetContract: p.TargetContract, PlasmaLimit: p.PlasmaLimit, DepositAsset: asset, DepositAmount: amount}, codec.U256{}, true, nil
	case definition.SettlementBuyStorageMethodName:
		var p buyStorageParams
		if err := unpack(&p); err != nil {
			return 0, nil, codec.U256{}, false, fmt.Errorf("unpack %s: %w", method.Name, err)
		}
		fee, err := codec.U256FromBig(b.Amount)
		if err != nil {
			return 0, nil, codec.U256{}, false, fmt.Errorf("fee: %w", err)
		}
		return p.DomainId, codec.BuyStorageArgs{ContractID: p.ContractId, Bytes: p.Bytes}, fee, true, nil
	}
	return 0, nil, codec.U256{}, false, nil
}

// findSend returns the account block hashed sourceHash. The block must be listed in the
// momentum content and present in dm.AccountBlocks with a matching header; either lookup
// failing reports not found. Descendant blocks are not searched: momentum content lists
// top-level blocks only.
func findSend(dm *nom.DetailedMomentum, sourceHash types.Hash) (*nom.AccountBlock, bool) {
	var entry *types.AccountHeader
	for _, h := range dm.Momentum.Content {
		if h.Hash == sourceHash {
			entry = h
			break
		}
	}
	if entry == nil {
		return nil, false
	}
	for _, b := range dm.AccountBlocks {
		if b.Header() == *entry {
			return b, true
		}
	}
	return nil, false
}

// sendValue returns the deposit asset and amount a send carries. A send with no value maps
// to the zero AssetID and zero amount, whatever token standard it names.
func sendValue(b *nom.AccountBlock) (codec.AssetID, codec.U256, error) {
	if b.Amount == nil || b.Amount.Sign() == 0 {
		return codec.AssetID{}, codec.U256{}, nil
	}
	amount, err := codec.U256FromBig(b.Amount)
	if err != nil {
		return codec.AssetID{}, codec.U256{}, err
	}
	return codec.AssetIDFromZTS(b.TokenStandard), amount, nil
}

// assembleChunked checks the Start and chunk sends of the finalize f against f and against each
// other, and returns the kind-8 tail built from the Start's arguments and the payload the chunks
// assemble to, in chunk_index order. The checks are those Settlement applies at the Start and
// Chunk receives: a user send to Settlement from f's sender, the same domainId and payloadHash,
// one chunk per index from 0, every chunk MaxChunkData bytes but the last, which holds the rest
// of total_size. The tail's ChunksHash is the SHA3-256 of the chunk sends' chunk_hash fields in
// chunk_index order.
func assembleChunked(f *nom.AccountBlock, p finalizeParams, chunked []*nom.AccountBlock, cfg codec.RuntimeConfig) (codec.ChunkedInputFinalizeArgs, []byte, error) {
	var zero codec.ChunkedInputFinalizeArgs
	if len(chunked) == 0 {
		return zero, nil, errors.New("the finalize names no chunk sends")
	}
	for i, c := range chunked {
		if c.BlockType != nom.BlockTypeUserSend {
			return zero, nil, fmt.Errorf("source %d is not a user send", i)
		}
		if c.ToAddress != types.SettlementContract {
			return zero, nil, fmt.Errorf("source %d is not sent to Settlement", i)
		}
		if c.Address != f.Address {
			return zero, nil, fmt.Errorf("source %d is from %s, not the finalize's sender %s", i, c.Address, f.Address)
		}
	}

	start := chunked[0]
	sm, err := definition.ABISettlement.MethodById(start.Data)
	if err != nil || sm.Name != definition.SettlementChunkedInputStartMethodName {
		return zero, nil, errors.New("the first source is not a ChunkedInputStart")
	}
	var sp startParams
	if err := definition.ABISettlement.UnpackMethod(&sp, sm.Name, start.Data); err != nil {
		return zero, nil, fmt.Errorf("unpack %s: %w", sm.Name, err)
	}
	if sp.DomainId != p.DomainId || sp.PayloadHash != p.PayloadHash {
		return zero, nil, errors.New("the start names another domain or payload hash")
	}
	if sp.ChunkCount == 0 || uint64(len(chunked)-1) != uint64(sp.ChunkCount) {
		return zero, nil, fmt.Errorf("the start declares %d chunks, the finalize names %d chunk sends", sp.ChunkCount, len(chunked)-1)
	}
	if sp.TotalSize <= uint64(sp.ChunkCount-1)*constants.MaxChunkData {
		return zero, nil, fmt.Errorf("total_size %d leaves the last of %d chunks empty", sp.TotalSize, sp.ChunkCount)
	}

	if sp.TotalSize > uint64(cfg.MaxChunkedPayload) {
		return zero, nil, fmt.Errorf("total_size %d exceeds max_chunked_payload %d", sp.TotalSize, cfg.MaxChunkedPayload)
	}

	var payload, chunkHashes []byte
	for i, c := range chunked[1:] {
		cm, err := definition.ABISettlement.MethodById(c.Data)
		if err != nil || cm.Name != definition.SettlementChunkedInputChunkMethodName {
			return zero, nil, fmt.Errorf("source %d is not a ChunkedInputChunk", i+1)
		}
		var cp chunkParams
		if err := definition.ABISettlement.UnpackMethod(&cp, cm.Name, c.Data); err != nil {
			return zero, nil, fmt.Errorf("unpack %s: %w", cm.Name, err)
		}
		if cp.DomainId != p.DomainId || cp.PayloadHash != p.PayloadHash {
			return zero, nil, fmt.Errorf("chunk %d names another domain or payload hash", i)
		}
		if uint64(cp.ChunkIndex) != uint64(i) {
			return zero, nil, fmt.Errorf("chunk send %d carries chunk_index %d", i, cp.ChunkIndex)
		}
		want := uint64(constants.MaxChunkData)
		if uint32(i) == sp.ChunkCount-1 {
			want = sp.TotalSize - uint64(sp.ChunkCount-1)*constants.MaxChunkData
		}
		if uint64(len(cp.ChunkData)) != want {
			return zero, nil, fmt.Errorf("chunk %d holds %d bytes, want %d", i, len(cp.ChunkData), want)
		}
		payload = append(payload, cp.ChunkData...)
		chunkHashes = append(chunkHashes, cp.ChunkHash[:]...)
	}
	return codec.ChunkedInputFinalizeArgs{
		TargetContract: sp.TargetContract,
		PlasmaLimit:    sp.PlasmaLimit,
		PayloadHash:    p.PayloadHash,
		TotalSize:      sp.TotalSize,
		ChunksHash:     types.NewHash(chunkHashes),
	}, payload, nil
}
