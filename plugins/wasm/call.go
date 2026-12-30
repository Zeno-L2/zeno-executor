package wasm

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/keys"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/module"
)

// callArgs is the kind-0/1 intersection the execution pipeline
// consumes; a Deposit is a CallL2 with an empty frame payload.
type callArgs struct {
	TargetContract types.Hash
	PlasmaLimit    uint64
	DepositAsset   codec.AssetID
	DepositAmount  codec.U256
	Payload        []byte
	// PayloadMismatch marks a kind-8 input whose assembled payload fails
	// its length or hash check: applyCall performs its reads, then
	// reports VALIDATION_FAILED with gas_used 0.
	PayloadMismatch bool
}

// toCallArgs projects a kind-0 or kind-1 input onto callArgs, reporting
// false for every other kind. A Deposit always gets an empty frame
// payload: the DepositArgs case leaves Payload nil.
func toCallArgs(args codec.InputArgs) (callArgs, bool) {
	switch a := args.(type) {
	case codec.CallL2Args:
		return callArgs{
			TargetContract: a.TargetContract,
			PlasmaLimit:    a.PlasmaLimit,
			DepositAsset:   a.DepositAsset,
			DepositAmount:  a.DepositAmount,
			Payload:        a.Payload,
		}, true
	case codec.DepositArgs:
		return callArgs{
			TargetContract: a.TargetContract,
			PlasmaLimit:    a.PlasmaLimit,
			DepositAsset:   a.DepositAsset,
			DepositAmount:  a.DepositAmount,
		}, true
	default:
		return callArgs{}, false
	}
}

// ErrChunksHashMismatch is returned by Apply for a kind-8 input whose
// supplied bytes, split into MaxChunkData pieces, do not hash to its
// chunks_hash. Such bytes are not the chunks Settlement accepted, so
// the input is not applied and gets no receipt: the batch driver
// halts on the error as a consistency fault.
var ErrChunksHashMismatch = errors.New("wasm: supplied bytes are not the accepted chunks")

// applyChunkedFinalize runs a kind-8 input as a call to its
// target_contract with the supplied bytes as the frame payload and no
// deposit. Before any state read it requires the bytes, split into
// MaxChunkData pieces, to hash to chunks_hash, and returns
// ErrChunksHashMismatch otherwise. Bytes that then are not total_size
// long, or do not hash to payload_hash, are VALIDATION_FAILED with
// gas_used 0 and no effects. Its reads and receipt contract_id and
// code_hash follow a call's. A call to WASM_DEPLOYER runs a deployer
// op, and a failed check on it carries a zero contract id.
func (p *Plugin) applyChunkedFinalize(state domain.StateAccess, ctx domain.InputContext, args codec.ChunkedInputFinalizeArgs) (domain.Effects, error) {
	if got := codec.PayloadChunksHash(ctx.SourceData); got != args.ChunksHash {
		return domain.Effects{}, fmt.Errorf("wasm: apply chunked input: %d supplied bytes hash to chunks_hash %s, the input's is %s: %w", len(ctx.SourceData), got, args.ChunksHash, ErrChunksHashMismatch)
	}
	mismatch := uint64(len(ctx.SourceData)) != args.TotalSize || hashOf(crypto.Hash(ctx.SourceData)) != args.PayloadHash
	if args.TargetContract == codec.WasmDeployer {
		if mismatch {
			return domain.Effects{Status: codec.StatusValidationFailed}, nil
		}
		return p.applyDeployer(state, ctx, callArgs{TargetContract: args.TargetContract, PlasmaLimit: args.PlasmaLimit, Payload: ctx.SourceData}, true)
	}
	return p.applyCall(state, ctx, callArgs{TargetContract: args.TargetContract, PlasmaLimit: args.PlasmaLimit, Payload: ctx.SourceData, PayloadMismatch: mismatch})
}

// applyCall runs the execution pipeline for a kind-0/1 input: two
// unconditional reserved reads, deployed-target detection, module
// loading, frame assembly and encoding, the per-input load charge,
// engine execution, and settlement.
func (p *Plugin) applyCall(state domain.StateAccess, ctx domain.InputContext, args callArgs) (domain.Effects, error) {
	// Both reserved reads are unconditional, in this order, and come
	// before any code-store lookup, so the observed key set depends
	// only on the input and never on cache warmth.
	codeHashLeaf, codeHashPresent, err := state.Read(derive(args.TargetContract, keyCodeHash))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: read code hash: %w", err)
	}
	preCodeHashLeaf, preCodeHashPresent, err := state.Read(derive(args.TargetContract, keyPreCodeHash))
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: read pre code hash: %w", err)
	}
	if codeHashPresent && len(codeHashLeaf) != len(types.Hash{}) {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: code hash leaf has width %d, want %d", len(codeHashLeaf), len(types.Hash{}))
	}
	if preCodeHashPresent && len(preCodeHashLeaf) != len(types.Hash{}) {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: pre code hash leaf has width %d, want %d", len(preCodeHashLeaf), len(types.Hash{}))
	}

	// Settlement rejects a plasma_limit above the input's max_input_gas
	// at the receive, so an admitted input never carries one. A larger
	// budget here means this node's view differs from the network's,
	// which is a halt rather than a committed status.
	if args.PlasmaLimit > ctx.RuntimeConfig.MaxInputGas {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: plasma_limit %d exceeds the input's max_input_gas %d", args.PlasmaLimit, ctx.RuntimeConfig.MaxInputGas)
	}
	gasBudget := args.PlasmaLimit
	s := settlement{
		ContractID:       args.TargetContract,
		GlobalInputIndex: ctx.GlobalInputIndex,
		L1Sender:         ctx.L1Sender,
		DepositAsset:     args.DepositAsset,
		DepositAmount:    args.DepositAmount,
		GasBudget:        gasBudget,
		State:            state,
		Caps:             ctx.Caps,
		RuntimeConfig:    ctx.RuntimeConfig,
	}

	// no code hash ⇒ no deployed target, full refund, gas_used = 0.
	if !codeHashPresent {
		return s.fail(codec.StatusValidationFailed, 0), nil
	}
	var codeHash types.Hash
	copy(codeHash[:], codeHashLeaf)
	s.CodeHash = codeHash
	if args.PayloadMismatch {
		return s.fail(codec.StatusValidationFailed, 0), nil
	}

	var preCodeHash types.Hash
	copy(preCodeHash[:], preCodeHashLeaf)

	frame := buildFrame(p.chainID, ctx, args, s.CodeHash)
	encodedFrame, err := frame.Encode()
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: encode frame: %w", err)
	}

	// The per-input load charge is paid before the module is compiled or run. Its inputs
	// are the module's shape, a pure function of the instrumented bytes, so the charge is
	// the same whether the shape comes from its code-store entry or from the module.
	shape, instrumented, err := p.moduleShape(codeHash, preCodeHash, preCodeHashPresent)
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: %w", err)
	}
	loadCost := module.LoadCost(shape)
	if gasBudget < loadCost {
		return s.fail(codec.StatusOutOfGas, gasBudget), nil
	}

	// A cached compiled module runs without loading or re-hashing the
	// instrumented module, which is nil here unless moduleShape loaded
	// it.
	hc := engine.HostContext{State: state, ContractID: args.TargetContract, MaxReturnData: ctx.RuntimeConfig.MaxReturnData}
	out, err := p.engine.Run(hc, s.CodeHash, instrumented, encodedFrame, gasBudget-loadCost)
	if errors.Is(err, engine.ErrNotCached) {
		instrumented, err = p.loadInstrumented(codeHash, preCodeHash, preCodeHashPresent)
		if err != nil {
			return domain.Effects{}, fmt.Errorf("wasm: apply call: %w", err)
		}
		out, err = p.engine.Run(hc, s.CodeHash, instrumented, encodedFrame, gasBudget-loadCost)
	}
	if err != nil {
		return domain.Effects{}, fmt.Errorf("wasm: apply call: run: %w", err)
	}
	out.GasUsed += loadCost

	return s.settle(out)
}

// buildFrame assembles the input frame a kind-0/1 invocation presents
// to the contract. Construction cannot fail (the only encodable error
// is the deposit asset's, raised by Encode), so it returns no error.
func buildFrame(chainID types.Hash, ctx domain.InputContext, args callArgs, codeHash types.Hash) codec.ExecutionInputFrame {
	return codec.ExecutionInputFrame{
		ContextVersion: codec.RuntimeProfileVersion,
		ChainID:        chainID,
		Caller:         callerHash(ctx.L1Sender),
		ContractID:     args.TargetContract,
		CodeHash:       codeHash,
		MomentumHeight: ctx.MomentumHeight,
		MomentumTime:   ctx.MomentumTime,
		MomentumHash:   ctx.MomentumHash,
		InputIndex:     ctx.GlobalInputIndex,
		DepositAsset:   args.DepositAsset,
		DepositAmount:  args.DepositAmount,
		Payload:        args.Payload,
	}
}

// callerHash is the L1 caller identity: SHA3-256("L1_CALLER:" || raw 20
// address bytes).
func callerHash(addr types.Address) types.Hash {
	return keys.Caller(addr)
}

// loadInstrumented returns the instrumented module for codeHash, re-deriving it from the
// assembled module when the memoized tier is absent or fails hash verification.
func (p *Plugin) loadInstrumented(codeHash, preCodeHash types.Hash, prePresent bool) ([]byte, error) {
	if instrumented, ok, err := p.store.get(entryInstrumentedModule, codeHash[:]); err != nil {
		return nil, fmt.Errorf("wasm: load instrumented: %w", err)
	} else if ok && CodeHash(instrumented) == codeHash {
		return instrumented, nil
	}

	if !prePresent {
		return nil, fmt.Errorf("wasm: load instrumented: no pre code hash for code hash %x", codeHash)
	}
	assembled, ok, err := p.store.get(entryAssembledModule, preCodeHash[:])
	if err != nil {
		return nil, fmt.Errorf("wasm: load instrumented: %w", err)
	}
	if !ok || CodeHash(assembled) != preCodeHash {
		return nil, fmt.Errorf("wasm: load instrumented: assembled module for pre code hash %x is unavailable locally; recovery required", preCodeHash)
	}

	instrumented, err := module.Instrument(assembled, moduleLimits())
	if err != nil {
		return nil, fmt.Errorf("wasm: load instrumented: instrument: %w", err)
	}
	if CodeHash(instrumented) != codeHash {
		return nil, fmt.Errorf("wasm: load instrumented: re-instrumented module hash mismatch for code hash %x", codeHash)
	}
	if err := p.store.put(entryInstrumentedModule, codeHash[:], instrumented); err != nil {
		return nil, fmt.Errorf("wasm: load instrumented: %w", err)
	}
	return instrumented, nil
}

// shapeRecordVersion is the first byte of a stored shape. A change to how Shape is counted
// bumps it, so older entries are re-derived instead of giving different gas.
const shapeRecordVersion = 1

// shapeRecordLen is the version byte plus the six big-endian u32 Shape fields.
const shapeRecordLen = 1 + 6*4

// encodeShape is the shape record: shapeRecordVersion, then the six module.Shape fields as
// big-endian u32 in declaration order.
func encodeShape(s module.Shape) []byte {
	b := make([]byte, shapeRecordLen)
	b[0] = shapeRecordVersion
	for i, v := range []uint32{s.InstrumentedBytes, s.Globals, s.Functions, s.DataSegments, s.ElementEntries, s.TableEntries} {
		binary.BigEndian.PutUint32(b[1+4*i:], v)
	}
	return b
}

// decodeShape reads a shape record. It reports false for any length other than
// shapeRecordLen or a version other than shapeRecordVersion.
func decodeShape(b []byte) (module.Shape, bool) {
	if len(b) != shapeRecordLen || b[0] != shapeRecordVersion {
		return module.Shape{}, false
	}
	u := func(i int) uint32 { return binary.BigEndian.Uint32(b[1+4*i:]) }
	return module.Shape{
		InstrumentedBytes: u(0),
		Globals:           u(1),
		Functions:         u(2),
		DataSegments:      u(3),
		ElementEntries:    u(4),
		TableEntries:      u(5),
	}, true
}

// storeShape derives instrumented's Shape and writes its entry under codeHash. An error ends the
// run, as a halt unless the disk failed.
func (p *Plugin) storeShape(codeHash types.Hash, instrumented []byte) (module.Shape, error) {
	shape, err := module.ShapeOf(instrumented)
	if err != nil {
		return module.Shape{}, fmt.Errorf("wasm: store shape: %w", err)
	}
	if err := p.store.put(entryModuleShape, codeHash[:], encodeShape(shape)); err != nil {
		return module.Shape{}, fmt.Errorf("wasm: store shape: %w", err)
	}
	return shape, nil
}

// moduleShape returns codeHash's Shape from its code-store entry. When the entry is absent
// or malformed it loads the instrumented module, stores its Shape and returns the loaded
// bytes as instrumented, so the caller does not load them again; instrumented is nil when
// the entry was present.
func (p *Plugin) moduleShape(codeHash, preCodeHash types.Hash, prePresent bool) (shape module.Shape, instrumented []byte, err error) {
	record, ok, err := p.store.get(entryModuleShape, codeHash[:])
	if err != nil {
		return module.Shape{}, nil, fmt.Errorf("wasm: module shape: %w", err)
	}
	if ok {
		if stored, ok := decodeShape(record); ok {
			return stored, nil, nil
		}
	}

	instrumented, err = p.loadInstrumented(codeHash, preCodeHash, prePresent)
	if err != nil {
		return module.Shape{}, nil, err
	}
	shape, err = p.storeShape(codeHash, instrumented)
	if err != nil {
		return module.Shape{}, nil, err
	}
	return shape, instrumented, nil
}
