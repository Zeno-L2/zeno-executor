// Package wasm is the WASM execution domain plugin: the domain.Domain implementation that
// interprets deterministic WebAssembly contracts. All WASM-specific logic lives here; the
// generic executor runtime never sees below this seam.
package wasm

import (
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/engine"
	"github.com/Zeno-L2/zeno-executor/plugins/wasm/internal/keys"
)

// Config is the plugin's construction-time configuration.
type Config struct {
	// NetworkName selects the fixed per-network chainID ("mainnet" |
	// "testnet" | a named devnet); chainID = SHA3-256("ZENON_WASM_L2:"
	// ‖ name), computed once at construction. chain_id is not
	// per-input.
	NetworkName string
	// CodeStorePath is the directory for the local, non-consensus code
	// store.
	CodeStorePath string
	// FetchModule, when set, selects simulate mode: an in-memory code
	// tier whose assembled-module misses call it.
	FetchModule func(sourceCodeHash types.Hash) (module []byte, found bool, err error)
	// RuntimeConfig is the domain's runtimeConfig. The plugin decodes
	// inputs and effects under it and enforces its max_input_gas,
	// max_return_data and max_execution_result. New rejects the zero
	// value.
	RuntimeConfig codec.RuntimeConfig
}

// minStateValueSize is the smallest max_state_value_size the plugin
// serves: the widest leaf it writes itself, a 32-byte code-hash leaf.
const minStateValueSize = 32

// Plugin is the WASM domain.Domain implementation.
type Plugin struct {
	cfg     Config
	chainID types.Hash
	store   codeTier
	engine  *engine.Engine
}

// New returns a WASM domain plugin, erroring on an empty NetworkName or an unusable
// CodeStorePath. With FetchModule set it keeps its code in memory and
// refuses a CodeStorePath.
func New(cfg Config) (*Plugin, error) {
	if cfg.NetworkName == "" {
		return nil, fmt.Errorf("wasm: NetworkName is required")
	}
	if cfg.RuntimeConfig == (codec.RuntimeConfig{}) {
		return nil, fmt.Errorf("wasm: RuntimeConfig is required")
	}
	if cfg.RuntimeConfig.MaxStateValueSize < minStateValueSize {
		return nil, fmt.Errorf("wasm: RuntimeConfig.MaxStateValueSize %d is below %d, the widest leaf the plugin writes", cfg.RuntimeConfig.MaxStateValueSize, minStateValueSize)
	}
	var store codeTier
	if cfg.FetchModule != nil {
		if cfg.CodeStorePath != "" {
			return nil, fmt.Errorf("wasm: CodeStorePath and FetchModule are mutually exclusive")
		}
		store = newMemTier(cfg.FetchModule, simModuleCacheBytes, simModuleCacheEntries)
	} else {
		disk, err := newCodeStore(cfg.CodeStorePath)
		if err != nil {
			return nil, fmt.Errorf("wasm: %w", err)
		}
		store = disk
	}
	eng, err := engine.New(cfg.RuntimeConfig.MaxReturnData)
	if err != nil {
		return nil, fmt.Errorf("wasm: %w", err)
	}
	return &Plugin{
		cfg:     cfg,
		chainID: keys.ChainID(cfg.NetworkName),
		store:   store,
		engine:  eng,
	}, nil
}

// Close releases the resources the plugin's engine owns. The Plugin is unusable afterward.
func (p *Plugin) Close() error {
	return p.engine.Close()
}

// Genesis returns the empty initial state; the WASM domain seeds no leaves before its first
// input.
func (p *Plugin) Genesis() domain.StateInit {
	return domain.StateInit{}
}

// DecodeInput turns a canonical payload into a typed Input.
//
// Its error return means halt: the canonical encoding is produced by
// our own input pipeline from an account block whose structure
// Settlement's method ABI already constrained, so a malformed encoding
// or a SourceData/kind mismatch is an internal fault, not a consensus
// outcome. An input_kind outside the implemented set {0, 1, 7, 8} is
// instead returned as Input{Unsupported: true} with a nil error, so
// Apply can emit the deterministic UNSUPPORTED_OPERATION status.
func (p *Plugin) DecodeInput(ctx domain.InputContext, payload []byte) (domain.Input, error) {
	in, err := codec.DecodeInput(payload, p.cfg.RuntimeConfig)
	if err != nil {
		if errors.Is(err, codec.ErrInvalidKind) {
			return Input{Ctx: ctx, Unsupported: true}, nil
		}
		return nil, fmt.Errorf("wasm: decode input: %w", err)
	}

	kind := in.Args.Kind()
	switch {
	case kind == codec.ChunkedInputFinalize:
		if len(ctx.SourceData) == 0 {
			return nil, fmt.Errorf("wasm: decode input: kind %d requires non-empty SourceData", kind)
		}
	case len(ctx.SourceData) != 0:
		return nil, fmt.Errorf("wasm: decode input: kind %d must not carry SourceData", kind)
	}

	return Input{Ctx: ctx, Args: in.Args}, nil
}

// Apply serves input kinds 0, 1, 7 and 8: CallL2 and Deposit, the
// storage purchase and the chunked input, each run as a call or a
// BuyStorage. A CallL2, Deposit or ChunkedInputFinalize whose target is
// WASM_DEPLOYER runs a deployer op (applyDeployer). Any other kind is
// UNSUPPORTED_OPERATION.
func (p *Plugin) Apply(state domain.StateAccess, in domain.Input) (domain.Effects, error) {
	input, ok := in.(Input)
	if !ok {
		return domain.Effects{}, fmt.Errorf("wasm: apply: unexpected input type %T", in)
	}
	if input.Unsupported {
		// Receipt fields: gasUsed 0, zero contractId/codeHash, no
		// outbox message. deposit_asset/deposit_amount live in the tail
		// that could not be decoded.
		return domain.Effects{Status: codec.StatusUnsupportedOperation}, nil
	}

	switch args := input.Args.(type) {
	case codec.BuyStorageArgs:
		return p.applyBuyStorage(state, args)
	case codec.ChunkedInputFinalizeArgs:
		return p.applyChunkedFinalize(state, input.Ctx, args)
	}

	callArgs, ok := toCallArgs(input.Args)
	if !ok {
		return domain.Effects{}, fmt.Errorf("wasm: apply: unexpected input kind %d", input.Args.Kind())
	}
	if callArgs.TargetContract == codec.WasmDeployer {
		return p.applyDeployer(state, input.Ctx, callArgs, false)
	}
	return p.applyCall(state, input.Ctx, callArgs)
}
