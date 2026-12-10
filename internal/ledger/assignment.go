package ledger

import "github.com/zenon-network/go-zenon/common/types"

// AssignmentEntry is one input Settlement assigned to a domain: the input at Ordinal in the
// domain's sequence, its global index, the send's hash, and the height of the momentum that
// confirms the send, and Settlement's input chain value after it.
type AssignmentEntry struct {
	Ordinal                uint64
	GlobalInputIndex       uint64
	SourceAccountBlockHash types.Hash
	SendMomentumHeight     uint64
	// InputChainValueAfter is the domain's input chain value after this
	// input, from Settlement's per-input record: inputChainValue_after.
	// It is the zero hash for an entry the source does not supply, which
	// the Follower does not check. The last entry of a momentum must
	// carry it: a zero value there is an assignment fault.
	InputChainValueAfter types.Hash
	// Chunked names, for a ChunkedInputFinalize, a ChunkedInputStart send
	// carrying the accepted record's arguments, then a ChunkedInputChunk
	// send carrying each accepted chunk, in chunk_index order; nil for
	// every other input.
	Chunked []SendRef
}

// SendRef names one L1 send and the height of the momentum that
// confirms it.
type SendRef struct {
	Hash   types.Hash
	Height uint64
}

// AssignmentSource returns the inputs Settlement admitted for domainID at the momentum
// (height, hash), as the entries for ordinals nextOrdinal, nextOrdinal+1, … in order. An error
// wrapping recovery.ErrHalted is a consistency fault; any other error is an outage.
type AssignmentSource interface {
	Assignment(domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]AssignmentEntry, error)
}
