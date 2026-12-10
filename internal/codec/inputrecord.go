package codec

import (
	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"
)

// InputRecord is what Settlement folds into a domain's input hash chain
// for each admitted input.
type InputRecord struct {
	InputEncoding  []byte        // the input's canonical encoding
	MomentumHeight uint64        // of the momentum that confirmed the send
	MomentumTime   uint64        // that momentum's TimestampUnix
	MomentumHash   types.Hash    // that momentum's hash
	L1Sender       types.Address // the send's Address
	UsedPlasma     uint64        // the send's TotalPlasma
	Fee            U256          // the layer-one fee the input paid at its receive
}

// Encode returns len(InputEncoding) (u32 BE) ‖ InputEncoding ‖
// MomentumHeight (u64 BE) ‖ MomentumTime (u64 BE) ‖ MomentumHash ‖
// L1Sender (20 bytes) ‖ UsedPlasma (u64 BE) ‖ Fee (u256 BE).
func (r InputRecord) Encode() []byte {
	w := &writer{}
	w.bytes(r.InputEncoding)
	w.u64(r.MomentumHeight)
	w.u64(r.MomentumTime)
	w.hash(r.MomentumHash)
	w.address(r.L1Sender)
	w.u64(r.UsedPlasma)
	w.u256(r.Fee)
	return w.buf
}

// NextInputChainValue returns SHA3-256(prev ‖ r.Encode()), the domain's
// input chain value after the input r records.
func NextInputChainValue(prev types.Hash, r InputRecord) types.Hash {
	return hashOf(crypto.Hash(prev[:], r.Encode()))
}
