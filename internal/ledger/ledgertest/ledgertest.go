// Package ledgertest builds Settlement input sends, answers
// Settlement's assignment for them over an in-memory chain and answers
// withdrawal caps and runtimeConfigs, for tests outside
// internal/ledger.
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

// Assign is AssignUnder with codec.Phase1RuntimeConfig.
func Assign(moms []*nom.DetailedMomentum, domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	return AssignUnder(codec.Phase1RuntimeConfig(), moms, domainID, height, hash, nextOrdinal)
}

// AssignUnder stands in for Settlement's assignment over moms, which ascend from height 1. Every
// top-level block whose Data unpacks as a CallL2 call is an accepted send, received in the
// momentum that holds it. Global indices count every domain's sends and ordinals count
// domainID's, both from 0, in moms order and then AccountBlocks order. Each entry carries the
// input chain value after its input, folded from the zero hash under cfg. Each
// record carries the input's global index, its ordinal among the inputs of its momentum, and
// the hash of cfg's encoding.
func AssignUnder(cfg codec.RuntimeConfig, moms []*nom.DetailedMomentum, domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	return AssignSplit(cfg, cfg, 0, moms, domainID, height, hash, nextOrdinal)
}

// AssignSplit is AssignUnder with domainID's inputs at ordinals below
// from folded under before and the rest under after, as Settlement
// folds them when a runtimeConfig change completes inside the
// momentum.
func AssignSplit(before, after codec.RuntimeConfig, from uint64, moms []*nom.DetailedMomentum, domainID uint32, height uint64, hash types.Hash, nextOrdinal uint64) ([]ledger.AssignmentEntry, error) {
	var (
		entries []ledger.AssignmentEntry
		global  uint64
		ordinal uint64
		found   bool
		chain   types.Hash
		trail   ledger.InputTrail
	)
	beforeHash, afterHash := types.NewHash(before.Encode()), types.NewHash(after.Encode())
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
				cfg, configHash := after, afterHash
				if ordinal < from {
					cfg, configHash = before, beforeHash
				}
				if in, err := ledger.DecodeAssignedInput(domainID, dm, global, b.Hash, cfg, nil); err == nil {
					if in.Ctx.MomentumHeight == trail.MomentumHeight {
						in.Ctx.MomentumInputOrdinal = trail.MomentumOrdinal + 1
					}
					trail = ledger.InputTrail{MomentumHeight: in.Ctx.MomentumHeight, MomentumOrdinal: in.Ctx.MomentumInputOrdinal}
					chain = codec.NextInputChainValue(chain, codec.InputRecord{
						InputEncoding:        in.Payload,
						GlobalInputIndex:     in.Ctx.GlobalInputIndex,
						MomentumInputOrdinal: in.Ctx.MomentumInputOrdinal,
						MomentumHeight:       in.Ctx.MomentumHeight,
						MomentumTime:         in.Ctx.MomentumTime,
						MomentumHash:         in.Ctx.MomentumHash,
						L1Sender:             in.Ctx.L1Sender,
						UsedPlasma:           in.Ctx.UsedPlasma,
						Fee:                  in.Fee,
						RuntimeConfigHash:    configHash,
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

// Configs is a ledger.ConfigSource whose domain holds Old at every
// height below Change and New from Change up; a zero Change serves
// New at every height. Before is absent at height 1.
type Configs struct {
	Old, New codec.RuntimeConfig
	Change   uint64
}

// RuntimeConfigs returns the configs at the end of height-1 and of
// height.
func (c Configs) RuntimeConfigs(_ uint32, height uint64, _, _ types.Hash) (ledger.RuntimeConfigs, error) {
	at := func(h uint64) codec.RuntimeConfig {
		if c.Change != 0 && h < c.Change {
			return c.Old
		}
		return c.New
	}
	out := ledger.RuntimeConfigs{After: at(height)}
	if height > 1 {
		out.Before = at(height - 1)
	}
	return out, nil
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
