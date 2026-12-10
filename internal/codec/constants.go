package codec

import "github.com/zenon-network/go-zenon/vm/constants"

// Version constants. Every version field this package encodes is one
// of these, checked first on decode and rejected with
// ErrUnknownVersion on mismatch.
const (
	ProtocolVersion        uint16 = 2
	RuntimeProfileVersion  uint16 = 1
	MeteringVersion        uint16 = 1
	ExecutionResultVersion uint16 = 1
	ReceiptVersion         uint16 = 1
	OutboxVersion          uint16 = 1
	DAModeVersion          uint16 = 1
	RuntimeConfigVersion   uint16 = 1
	PublicOutputsVersion   uint16 = 1
)

// DAModeBestEffort is the only DA mode Settlement approves for a
// domain.
const DAModeBestEffort uint8 = 0

// Limits enforced by the codec. Beyond these, the codec enforces only
// the RuntimeConfig its encoders and decoders take.
const (
	MaxStateKeySize = 32
	// MaxBatchInputs is Settlement's bound on the inputs of one batch.
	MaxBatchInputs       = constants.MaxBatchInputs
	MaxOutboxPayloadSize = 8 << 10
	MaxAssetsPerBatch    = 16
	// MaxMerkleProofDepth bounds the step count of a MerkleProof. It is
	// Settlement's bound: an outbox root has at most MaxBatchInputs x
	// 2^16 leaves, a receipt root at most MaxBatchInputs, and an event
	// root at most 2^16.
	MaxMerkleProofDepth = constants.MaxMerkleProofDepth
	// MaxStateProofBytes bounds one smt-v2 state proof: a 33-byte
	// header, 256 siblings of 32 bytes and a kind-2 proof's 68-byte
	// other leaf.
	MaxStateProofBytes = 8293
	// StorageReadGasPer32Bytes is the gas a storage_read charges for
	// each 32 bytes of the value it returns under metering_version 1.
	StorageReadGasPer32Bytes = 10
	// RuntimeReadValueBytes is the most value bytes the WASM runtime
	// reads itself in one input: the code hash, pre code hash and
	// owner leaves of 32 bytes each, the 1-byte upgrade policy leaf
	// and the 16-byte quota leaf. It counts the fixed leaves only, not
	// the custody-balance leaves.
	RuntimeReadValueBytes = 32 + 32 + 32 + 1 + 16
	// RuntimeReadKeys is the most distinct state keys the WASM runtime
	// reads itself in one input: the keys of the leaves counted in
	// RuntimeReadValueBytes. It counts the fixed leaves only, not the
	// custody-balance leaves.
	RuntimeReadKeys = 5
	// WitnessKeyGas is the gas the WASM runtime charges for each
	// distinct state key an input proves (the gas table's
	// witness_key.cost).
	WitnessKeyGas = 16000
)

// The Phase 1 runtimeConfig bounds, which Phase1RuntimeConfig returns.
// No encoder or decoder in this package reads them; each enforces the
// RuntimeConfig it takes. Code that reads one directly enforces the
// Phase 1 bound whatever its domain's runtimeConfig.
const (
	MaxStateValueSize     = 16 << 10
	MaxEventsPerExecution = 64
	MaxEventDataSize      = 1 << 10
	MaxTopicsPerEvent     = 4
	MaxOutboxPerExecution = 32
	// MaxOutboxPerResult is MaxOutboxPerExecution plus the deposit
	// refund's slot.
	MaxOutboxPerResult = MaxOutboxPerExecution + 1
	MaxCallPayload     = 8 << 10
	MaxReturnData      = 4 << 10
)

// OutboxMessage kind ordinals.
const (
	KindL2Delivery   uint8 = 0
	KindL1Withdrawal uint8 = 1
	KindL1Burn       uint8 = 2
)

// EmptyValueLength is the EMPTY deletion sentinel: a StateDiff value
// length prefix of 0xFFFFFFFF marks deletion rather than a present
// value of that length.
const EmptyValueLength uint32 = 0xFFFFFFFF
