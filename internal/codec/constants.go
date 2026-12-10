package codec

// Version constants. Every version field this package encodes is one
// of these, checked first on decode and rejected with
// ErrUnknownVersion on mismatch.
const (
	ProtocolVersion        uint16 = 1
	RuntimeProfileVersion  uint16 = 1
	MeteringVersion        uint16 = 1
	SerializationVersion   uint16 = 1
	StateDiffVersion       uint16 = 1
	ExecutionResultVersion uint16 = 1
	ReceiptVersion         uint16 = 1
	OutboxVersion          uint16 = 1
	DAModeVersion          uint16 = 1
	RuntimeConfigVersion   uint16 = 1
)

// Limits enforced by the codec. Beyond these, the codec enforces only
// the RuntimeConfig its encoders and decoders take.
const (
	MaxStateKeySize      = 32
	MaxBatchInputs       = 64
	MaxOutboxPayloadSize = 8 << 10
	MaxAssetsPerBatch    = 16
	// MaxMerkleProofDepth bounds the step count of a MerkleProof.
	MaxMerkleProofDepth = 32
)

// The Phase 1 runtimeConfig bounds, which Phase1RuntimeConfig carries.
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
