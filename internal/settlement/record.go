package settlement

import (
	"errors"
	"fmt"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/recovery"
)

// DomainRecordAt proves the domain's record against the state root of
// the momentum at height, which must hash to hash. ok is false when the
// domain is not registered there.
func (r *Reader) DomainRecordAt(domainID uint32, height uint64, hash types.Hash) (*definition.DomainRecord, bool, error) {
	ms, err := r.c.DetailedMomentumsByHeight(height, 1)
	if err != nil {
		return nil, false, err
	}
	m, err := checkedMomentum(ms, height)
	if err != nil {
		return nil, false, err
	}
	if m.Hash != hash {
		return nil, false, fmt.Errorf("settlement: node's momentum at height %d is %s, not %s", height, m.Hash, hash)
	}
	if m.Version < nom.StateRootMomentumVersion {
		return nil, false, fmt.Errorf("settlement: StateRootSpork is not active at height %d (momentum version %d)", height, m.Version)
	}
	// Build the view from this momentum: a second fetch could return a different momentum.
	v := &View{Height: height, c: r.c, root: m.StateRoot, time: m.TimestampUnix}

	rec, ok, err := v.DomainRecord(domainID)
	if err != nil {
		if errors.Is(err, recovery.ErrHalted) {
			if uerr := r.unchanged(height, hash); uerr != nil {
				return nil, false, uerr
			}
		}
		return nil, false, err
	}
	return rec, ok, nil
}
