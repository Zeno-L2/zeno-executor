// Package ledgertest builds Settlement input sends, answers Settlement's assignment for
// them over an in-memory chain and answers withdrawal caps, for tests outside internal/ledger.
package ledgertest

import (
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// SendData returns the ABI data of a Settlement CallL2 call for domainID carrying payload,
// with a zero target contract and a zero plasma limit.
func SendData(domainID uint32, payload []byte) []byte {
	return definition.ABISettlement.PackMethodPanic(definition.SettlementCallL2MethodName, domainID, types.Hash{}, uint64(0), payload)
}

// Assign stands in for Settlement's assignment over moms, which ascend from height 1. Every
// top-level block whose Data unpacks as a CallL2 call is an accepted send, received in the
// momentum that holds it. Global indices count every domain's sends and ordinals count
// domainID's, both from 0, in moms order and then AccountBlocks order. Each entry carries the
// input chain value after its input, folded from the zero hash under Phase1RuntimeConfig.
func Assign(moms []*nom.DetailedMomentum, domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	var (
		entries []ledger.AssignmentEntry
		global  uint64
		ordinal uint64
		found   bool
		chain   types.Hash
	)
	for _, dm := range moms {
		h := dm.Momentum.Height
		if h > height {
			break
		}
		if h == height {
			if dm.Momentum.Hash != hash {
				break
			}
			found = true
			if nextOrdinal != ordinal {
				return nil, fmt.Errorf("%w: ledgertest: next ordinal %d, Settlement's is %d at height %d", recovery.ErrHalted, nextOrdinal, ordinal, height)
			}
		}
		for _, b := range dm.AccountBlocks {
			var p struct {
				DomainId       uint32
				TargetContract types.Hash
				PlasmaLimit    uint64
				Payload        []byte
			}
			if err := definition.ABISettlement.UnpackMethod(&p, definition.SettlementCallL2MethodName, b.Data); err != nil {
				continue
			}
			if p.DomainId == domainID {
				var value types.Hash
				if in, err := ledger.DecodeAssignedInput(domainID, dm, global, b.Hash, codec.Phase1RuntimeConfig, nil); err == nil {
					chain = codec.NextInputChainValue(chain, codec.InputRecord{
						InputEncoding:  in.Payload,
						MomentumHeight: in.Ctx.MomentumHeight,
						MomentumTime:   in.Ctx.MomentumTime,
						MomentumHash:   in.Ctx.MomentumHash,
						L1Sender:       in.Ctx.L1Sender,
						UsedPlasma:     in.Ctx.UsedPlasma,
						Fee:            in.Fee,
					})
					value = chain
				}
				if h == height {
					entries = append(entries, ledger.AssignmentEntry{
						Ordinal:                ordinal,
						GlobalInputIndex:       global,
						SourceAccountBlockHash: b.Hash,
						SendMomentumHeight:     height,
						InputChainValueAfter:   value,
					})
				}
				ordinal++
			}
			global++
		}
	}
	if !found {
		return nil, fmt.Errorf("ledgertest: no momentum at height %d with hash %s", height, hash)
	}
	return entries, nil
}

// Caps is a ledger.CapSource that answers its own value for every domain, momentum and asset.
type Caps codec.U256

func (c Caps) MaxBatchWithdrawals(_ uint32, _ uint64, _ types.Hash, assets []codec.AssetID) ([]codec.U256, error) {
	out := make([]codec.U256, len(assets))
	for i := range out {
		out[i] = codec.U256(c)
	}
	return out, nil
}
