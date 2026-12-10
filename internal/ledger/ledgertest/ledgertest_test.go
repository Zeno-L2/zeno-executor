package ledgertest_test

import (
	"math/big"
	"reflect"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/ledger"
	"github.com/Zeno-L2/zeno-executor/internal/ledger/ledgertest"
)

func hashByte(b byte) types.Hash {
	var h types.Hash
	h[0] = b
	return h
}

func momentum(height uint64, blocks ...*nom.AccountBlock) *nom.DetailedMomentum {
	var h types.Hash
	h[7] = byte(height)
	return &nom.DetailedMomentum{
		Momentum: &nom.Momentum{
			Height:        height,
			Hash:          h,
			TimestampUnix: 1000 + height,
			Content:       nom.NewMomentumContent(blocks),
		},
		AccountBlocks: blocks,
	}
}

func callL2Send(id byte, domainID uint32, payload []byte) *nom.AccountBlock {
	return &nom.AccountBlock{
		Address:       types.Address{0: id},
		Height:        uint64(id),
		Hash:          hashByte(id),
		ToAddress:     types.SettlementContract,
		BlockType:     nom.BlockTypeUserSend,
		Amount:        big.NewInt(0),
		TokenStandard: types.ZnnTokenStandard,
		TotalPlasma:   21000 + uint64(id),
		Data:          ledgertest.SendData(domainID, payload),
	}
}

// settled is one input of the domain with the momentum fields go-zenon
// records for it.
type settled struct {
	block   *nom.AccountBlock
	payload []byte
	global  uint64
	height  uint64
	time    uint64
	hash    types.Hash
}

// goZenonChainValues folds go-zenon's InputRecord over ins, counting each
// record's momentum ordinal as go-zenon does: the earlier inputs of the
// domain with the same momentum height.
func goZenonChainValues(t *testing.T, ins []settled) []types.Hash {
	t.Helper()
	cfgHash := types.NewHash(codec.Phase1RuntimeConfig().Encode())
	var (
		prev    types.Hash
		ordinal = map[uint64]uint32{}
		out     []types.Hash
	)
	for _, in := range ins {
		enc, err := codec.Input{
			SourceAccountBlockHash: in.block.Hash,
			Args:                   codec.CallL2Args{Payload: in.payload},
		}.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		prev = definition.NextInputChainValue(prev, &definition.InputRecord{
			InputEncoding:        enc,
			GlobalInputIndex:     in.global,
			MomentumInputOrdinal: ordinal[in.height],
			MomentumHeight:       in.height,
			MomentumTime:         in.time,
			MomentumHash:         in.hash,
			L1Sender:             in.block.Address,
			UsedPlasma:           in.block.TotalPlasma,
			RuntimeConfigHash:    cfgHash,
		})
		ordinal[in.height]++
		out = append(out, prev)
	}
	return out
}

func TestAssignChainValuesMatchGoZenonAcrossMomentumOrdinals(t *testing.T) {
	const domain, other = 7, 9
	a := callL2Send(0x11, domain, []byte("a"))
	skip := callL2Send(0x12, other, []byte("x"))
	b := callL2Send(0x13, domain, []byte("b"))
	c := callL2Send(0x14, domain, []byte("c"))
	moms := []*nom.DetailedMomentum{
		momentum(1),
		momentum(2, a, skip, b),
		momentum(3, c),
	}

	ins := []settled{
		{a, []byte("a"), 0, 2, moms[1].Momentum.TimestampUnix, moms[1].Momentum.Hash},
		{b, []byte("b"), 2, 2, moms[1].Momentum.TimestampUnix, moms[1].Momentum.Hash},
		{c, []byte("c"), 3, 3, moms[2].Momentum.TimestampUnix, moms[2].Momentum.Hash},
	}
	want := goZenonChainValues(t, ins)

	first, err := ledgertest.Assign(moms, domain, 2, moms[1].Momentum.Hash, 0)
	if err != nil {
		t.Fatalf("Assign at height 2: %v", err)
	}
	second, err := ledgertest.Assign(moms, domain, 3, moms[2].Momentum.Hash, 2)
	if err != nil {
		t.Fatalf("Assign at height 3: %v", err)
	}
	got := append(append([]types.Hash{}, entryValues(first)...), entryValues(second)...)
	if len(got) != len(want) {
		t.Fatalf("got %d chain values, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("input %d: chain value %s, want go-zenon's %s", i, got[i], want[i])
		}
	}
}

func entryValues(es []ledger.AssignmentEntry) []types.Hash {
	out := make([]types.Hash, len(es))
	for i, e := range es {
		out[i] = e.InputChainValueAfter
	}
	return out
}

func TestAssignSplit(t *testing.T) {
	phase1 := codec.Phase1RuntimeConfig()
	raised := codec.Phase1RuntimeConfig()
	raised.MaxCallPayload = 8193
	moms := []*nom.DetailedMomentum{
		momentum(1),
		momentum(2, callL2Send(1, 1, []byte{1}), callL2Send(2, 1, []byte{2})),
	}
	hash := moms[1].Momentum.Hash

	split, err := ledgertest.AssignSplit(phase1, raised, 1, moms, 1, 2, hash, 0)
	if err != nil {
		t.Fatalf("AssignSplit: %v", err)
	}
	if len(split) != 2 {
		t.Fatalf("got %d entries, want 2", len(split))
	}
	fold := func(prev types.Hash, ordinal uint32, global uint64, b *nom.AccountBlock, cfg codec.RuntimeConfig) types.Hash {
		in, err := ledger.DecodeAssignedInput(1, moms[1], global, b.Hash, cfg, nil)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		return codec.NextInputChainValue(prev, codec.InputRecord{
			InputEncoding:        in.Payload,
			GlobalInputIndex:     in.Ctx.GlobalInputIndex,
			MomentumInputOrdinal: ordinal,
			MomentumHeight:       in.Ctx.MomentumHeight,
			MomentumTime:         in.Ctx.MomentumTime,
			MomentumHash:         in.Ctx.MomentumHash,
			L1Sender:             in.Ctx.L1Sender,
			UsedPlasma:           in.Ctx.UsedPlasma,
			Fee:                  in.Fee,
			RuntimeConfigHash:    types.NewHash(cfg.Encode()),
		})
	}
	first := fold(types.Hash{}, 0, 0, moms[1].AccountBlocks[0], phase1)
	second := fold(first, 1, 1, moms[1].AccountBlocks[1], raised)
	if split[0].InputChainValueAfter != first || split[1].InputChainValueAfter != second {
		t.Fatalf("values = %x, %x; want %x, %x", split[0].InputChainValueAfter, split[1].InputChainValueAfter, first, second)
	}

	under, err := ledgertest.AssignUnder(raised, moms, 1, 2, hash, 0)
	if err != nil {
		t.Fatalf("AssignUnder: %v", err)
	}
	same, err := ledgertest.AssignSplit(raised, raised, 0, moms, 1, 2, hash, 0)
	if err != nil {
		t.Fatalf("AssignSplit: %v", err)
	}
	if !reflect.DeepEqual(under, same) {
		t.Fatalf("AssignUnder = %+v, AssignSplit(cfg, cfg, 0) = %+v", under, same)
	}
}
