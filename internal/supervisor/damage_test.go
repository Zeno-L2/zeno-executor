package supervisor

import (
	"fmt"
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
)

// damagedLines are the fields of a log line that the hash of its block
// covers, each damaged alone.
var damagedLines = map[string]func(r *SendRecord){
	"dataHash":     func(r *SendRecord) { r.DataHash[3] ^= 1 },
	"data":         func(r *SendRecord) { r.DataHex = "00" + r.DataHex[2:] },
	"data, no hex": func(r *SendRecord) { r.DataHex = "zz" + r.DataHex[2:] },
	"previousHash": func(r *SendRecord) { r.PreviousHex = "11" + r.PreviousHex[2:] },
}

func TestResolveSendOfADamagedLine(t *testing.T) {
	for name, damage := range damagedLines {
		t.Run(name, func(t *testing.T) {
			f := newResolveFixture(t)
			f.blk.Hash = f.blk.ComputeHash()
			f.r.Hash, f.r.DataHex, f.r.PreviousHex = f.blk.Hash, fmt.Sprintf("%x", f.data), f.blk.PreviousHash.String()
			f.received()
			damage(&f.r)
			f.mustResolve(sendCheck{Outcome: OutcomeAccepted})
		})
	}

	t.Run("a block with other data under the recorded hash", func(t *testing.T) {
		f := newResolveFixture(t)
		f.blk.Hash = f.blk.ComputeHash()
		f.r.Hash, f.r.DataHex = f.blk.Hash, fmt.Sprintf("%x", f.data)
		f.received()
		for _, data := range [][]byte{nil, append([]byte{1}, f.data...)} {
			f.blk.Data = data
			if got, err := f.resolve(); err == nil || got.Outcome != "" || got.Fault != nil {
				t.Fatalf("resolveSend = %+v, %v; want an error and no outcome", got, err)
			}
		}
	})
}

// TestSubmitRepricesTheSendOfADamagedLine damages the record a restart
// read, for a pooled send that pays less than the fusion price.
func TestSubmitRepricesTheSendOfADamagedLine(t *testing.T) {
	for name, damage := range damagedLines {
		t.Run(name, func(t *testing.T) {
			h := newSubmitHarness(t, 1)
			h.node.momentum = testMomentum(3, 1000)
			h.hold(1, 0)
			h.step()
			h.wantPublished(1)
			b0 := h.lastBlock()
			damage(&h.sub.pending[laneBatch].r)
			h.atMomentum(3, 1500, 43)
			h.step()
			h.wantPublished(2)
			b1 := h.lastBlock()
			if b1.Height != b0.Height || b1.PreviousHash != b0.PreviousHash || types.NewHash(b1.Data) != types.NewHash(b0.Data) || b1.FusedPlasma <= b0.FusedPlasma {
				t.Fatalf("the replacement %+v is no copy of %+v that pays more", b1, b0)
			}
			r, _ := h.last()
			if r.Hash != b1.Hash || r.DataHash != types.NewHash(b0.Data) || r.DataHex != fmt.Sprintf("%x", b0.Data) || r.PreviousHex != b0.PreviousHash.String() {
				t.Fatalf("the replacement's record %+v keeps the damage", r)
			}
		})
	}
}
