package codec

import (
	"fmt"

	"github.com/zenon-network/go-zenon/vm/constants"
)

// storage_fees ordinals.
const (
	StorageFeesSettlementQuota uint8 = 0
	StorageFeesRuntime         uint8 = 1
)

// RuntimeConfig is a domain's runtimeConfig: the bounds
// of its runtime's input and output envelope and its storage-fee
// layer. Its fields match go-zenon's definition.RuntimeConfig in name,
// order and width.
type RuntimeConfig struct {
	MaxCallPayload uint32
	MaxInputGas    uint64
	// MaxReturnData bounds an ExecutionResult's ReturnData, which on
	// REVERT is the revert data. It does not bound a ContractEffects
	// blob's ReturnData: an oversized one must decode, so that
	// plugins/wasm's step 7 rejects it as RESULT_TOO_LARGE.
	MaxReturnData         uint32
	MaxExecutionResult    uint32
	MaxStateValueSize     uint32
	MaxEventsPerExecution uint16
	MaxEventDataSize      uint32
	MaxTopicsPerEvent     uint8
	MaxOutboxPerExecution uint16
	MaxChunkedPayload     uint32
	StorageFees           uint8
}

// Phase1RuntimeConfig is the runtimeConfig of the attested WASM test
// domain: the WASM domain defaults with max_input_gas = 10^8, the value
// metering_version = 1 is sized for. The Phase 1 execution and
// serialization conformance vectors assume these bounds. Nothing
// assigns to it; a caller that needs other bounds changes a copy.
var Phase1RuntimeConfig = RuntimeConfig{
	MaxCallPayload:        MaxCallPayload,
	MaxInputGas:           100_000_000,
	MaxReturnData:         MaxReturnData,
	MaxExecutionResult:    32 << 10,
	MaxStateValueSize:     MaxStateValueSize,
	MaxEventsPerExecution: MaxEventsPerExecution,
	MaxEventDataSize:      MaxEventDataSize,
	MaxTopicsPerEvent:     MaxTopicsPerEvent,
	MaxOutboxPerExecution: MaxOutboxPerExecution,
	MaxChunkedPayload:     256 << 10,
	StorageFees:           StorageFeesSettlementQuota,
}

// maxOutboxPerResult is the ExecutionResult outbox bound: the
// contract's own MaxOutboxPerExecution messages plus one slot for the
// runtime-emitted deposit refund, which sits outside the contract's
// own cap.
func (c RuntimeConfig) maxOutboxPerResult() int { return int(c.MaxOutboxPerExecution) + 1 }

// Encode returns c's version-1 encoding, the 40 bytes
// DecodeRuntimeConfig reads. It does not check Settlement's bounds.
func (c RuntimeConfig) Encode() []byte {
	var w writer
	w.u16(RuntimeConfigVersion)
	w.u32(c.MaxCallPayload)
	w.u64(c.MaxInputGas)
	w.u32(c.MaxReturnData)
	w.u32(c.MaxExecutionResult)
	w.u32(c.MaxStateValueSize)
	w.u16(c.MaxEventsPerExecution)
	w.u32(c.MaxEventDataSize)
	w.u8(c.MaxTopicsPerEvent)
	w.u16(c.MaxOutboxPerExecution)
	w.u32(c.MaxChunkedPayload)
	w.u8(c.StorageFees)
	return w.buf
}

// DecodeRuntimeConfig decodes a version-1 RuntimeConfig and rejects
// one outside the bounds Settlement applies at RegisterDomain.
func DecodeRuntimeConfig(b []byte) (RuntimeConfig, error) {
	var c RuntimeConfig
	r := newReader(b)

	v, err := r.u16()
	if err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if v != RuntimeConfigVersion {
		return c, fmt.Errorf("codec: decode runtime config: %w", ErrUnknownVersion)
	}

	if c.MaxCallPayload, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxInputGas, err = r.u64(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxReturnData, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxExecutionResult, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxStateValueSize, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxEventsPerExecution, err = r.u16(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxEventDataSize, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxTopicsPerEvent, err = r.u8(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxOutboxPerExecution, err = r.u16(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.MaxChunkedPayload, err = r.u32(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if c.StorageFees, err = r.u8(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}
	if err := r.end(); err != nil {
		return c, fmt.Errorf("codec: decode runtime config: %w", err)
	}

	if c.MaxCallPayload == 0 ||
		c.MaxInputGas == 0 ||
		c.MaxReturnData == 0 ||
		c.MaxEventsPerExecution == 0 ||
		c.MaxTopicsPerEvent == 0 ||
		c.MaxOutboxPerExecution == 0 ||
		c.MaxChunkedPayload == 0 ||
		c.MaxCallPayload > constants.MaxOnChainCommitmentSize ||
		!constants.IsInputGasInBounds(c.MaxInputGas) ||
		c.MaxReturnData > c.MaxExecutionResult ||
		!constants.IsRuntimeValueInBounds(c.MaxExecutionResult) ||
		!constants.IsRuntimeValueInBounds(c.MaxStateValueSize) ||
		!constants.IsRuntimeValueInBounds(c.MaxEventDataSize) ||
		(c.StorageFees != StorageFeesSettlementQuota && c.StorageFees != StorageFeesRuntime) {
		return RuntimeConfig{}, fmt.Errorf("codec: decode runtime config: %w", ErrRuntimeConfigOutOfBounds)
	}
	return c, nil
}
