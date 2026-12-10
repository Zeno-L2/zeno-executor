package ledger

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

// chainFixture holds a momentum stream of mixed input kinds, and the
// input records Settlement would store for it, built from literals
// rather than from the follower's own output.
type chainFixture struct {
	moms    []*nom.DetailedMomentum
	ins     []codec.Input
	heights []uint64
}

func newChainFixture(t *testing.T) *chainFixture {
	t.Helper()
	znn := codec.AssetIDFromZTS(types.ZnnTokenStandard)
	seven := codec.U256{}
	seven[31] = 7
	fx := &chainFixture{
		ins: []codec.Input{
			{SourceAccountBlockHash: testHash(0x71), Args: codec.CallL2Args{TargetContract: testHash(0x33), PlasmaLimit: 9, DepositAsset: znn, DepositAmount: seven, Payload: []byte("p")}},
			{SourceAccountBlockHash: testHash(0x72), Args: codec.DepositArgs{TargetContract: testHash(0x33), PlasmaLimit: 9, DepositAsset: znn, DepositAmount: seven}},
			{SourceAccountBlockHash: testHash(0x73), Args: codec.BuyStorageArgs{ContractID: testHash(0x34), Bytes: 64}},
			{SourceAccountBlockHash: testHash(0x74), Args: codec.CallL2Args{TargetContract: testHash(0x33), PlasmaLimit: 9, Payload: []byte("q")}},
		},
		heights: []uint64{2, 2, 2, 3},
	}
	var sends []*nom.AccountBlock
	for i, in := range fx.ins {
		b := sendFor(t, i, in)
		b.TotalPlasma = uint64(21000 + 7*i)
		sends = append(sends, b)
	}
	fx.moms = []*nom.DetailedMomentum{
		newMomentum(1, types.Hash{}, nil),
		newMomentum(2, momHash(1), append(append([]*nom.AccountBlock{}, sends[:3]...), receiveBlock(2))),
		newMomentum(3, momHash(2), []*nom.AccountBlock{sends[3], receiveBlock(3)}),
	}
	return fx
}

// records returns the records Settlement stores, with mutate applied to
// the record at index at (at < 0 mutates none).
func (fx *chainFixture) records(t *testing.T, at int, mutate func(*codec.InputRecord)) []codec.InputRecord {
	t.Helper()
	fees := []uint8{0, 0, 5, 0}
	ordinals := []uint32{0, 1, 2, 0}
	configHash := types.NewHash(codec.Phase1RuntimeConfig().Encode())
	out := make([]codec.InputRecord, len(fx.ins))
	for i, in := range fx.ins {
		enc, err := in.Encode(codec.Phase1RuntimeConfig())
		if err != nil {
			t.Fatalf("encode %d: %v", i, err)
		}
		dm := fx.moms[fx.heights[i]-1]
		r := codec.InputRecord{
			InputEncoding:        enc,
			GlobalInputIndex:     uint64(i),
			MomentumInputOrdinal: ordinals[i],
			MomentumHeight:       fx.heights[i],
			MomentumTime:         1000 + fx.heights[i],
			MomentumHash:         dm.Momentum.Hash,
			L1Sender:             testAddr(byte(0x40 + i)),
			UsedPlasma:           uint64(21000 + 7*i),
			RuntimeConfigHash:    configHash,
		}
		r.Fee[31] = fees[i]
		if i == at {
			mutate(&r)
		}
		out[i] = r
	}
	return out
}

func chainValues(recs []codec.InputRecord) []types.Hash {
	var prev types.Hash
	out := make([]types.Hash, len(recs))
	for i, r := range recs {
		prev = codec.NextInputChainValue(prev, r)
		out[i] = prev
	}
	return out
}

func (fx *chainFixture) follower(t *testing.T, vals []types.Hash, cfg Config) *Follower {
	t.Helper()
	fn := func(height uint64, _ types.Hash, next uint64) ([]AssignmentEntry, error) {
		var entries []AssignmentEntry
		for i := range fx.ins {
			if fx.heights[i] != height || uint64(i) < next {
				continue
			}
			e := AssignmentEntry{Ordinal: uint64(i), GlobalInputIndex: uint64(i), SourceAccountBlockHash: fx.ins[i].SourceAccountBlockHash, SendMomentumHeight: height}
			if vals != nil {
				e.InputChainValueAfter = vals[i]
			}
			entries = append(entries, e)
		}
		return entries, nil
	}
	cfg.Configs, cfg.DomainID, cfg.ConfirmationDepth = phase1Configs(), 1, 1
	cfg.Source = &fakeSource{frontier: 4, moms: fx.moms}
	cfg.Assignments = &fakeAssignments{fn: fn}
	f, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return f
}

func drainErr(f *Follower) ([]Input, error) {
	var got []Input
	for {
		in, ok, err := f.Next()
		if err != nil {
			return got, err
		}
		if !ok {
			return got, nil
		}
		got = append(got, in)
	}
}

func TestFollowerChainMatchesEveryRecordField(t *testing.T) {
	fx := newChainFixture(t)
	vals := chainValues(fx.records(t, -1, nil))
	got, err := drainErr(fx.follower(t, vals, Config{StartHeight: 1}))
	if err != nil || len(got) != 4 {
		t.Fatalf("drain = (%d inputs, %v), want 4 inputs and no fault", len(got), err)
	}
	wantFee := []uint8{0, 0, 5, 0}
	for i, in := range got {
		if in.Fee[31] != wantFee[i] {
			t.Fatalf("input %d: fee %x, want %d", i, in.Fee, wantFee[i])
		}
	}
}

func TestFollowerHaltsOnAnyDifferingRecordField(t *testing.T) {
	fx := newChainFixture(t)
	mutations := map[string]func(*codec.InputRecord){
		"input encoding":         func(r *codec.InputRecord) { r.InputEncoding = append(append([]byte{}, r.InputEncoding...), 0) },
		"momentum height":        func(r *codec.InputRecord) { r.MomentumHeight++ },
		"momentum time":          func(r *codec.InputRecord) { r.MomentumTime++ },
		"momentum hash":          func(r *codec.InputRecord) { r.MomentumHash[5] ^= 1 },
		"sender":                 func(r *codec.InputRecord) { r.L1Sender[19] ^= 1 },
		"used plasma":            func(r *codec.InputRecord) { r.UsedPlasma++ },
		"fee":                    func(r *codec.InputRecord) { r.Fee[31]++ },
		"global input index":     func(r *codec.InputRecord) { r.GlobalInputIndex++ },
		"momentum input ordinal": func(r *codec.InputRecord) { r.MomentumInputOrdinal++ },
		"runtime config hash":    func(r *codec.InputRecord) { r.RuntimeConfigHash[7] ^= 1 },
	}
	for name, mut := range mutations {
		for at := range fx.ins {
			vals := chainValues(fx.records(t, at, mut))
			got, err := drainErr(fx.follower(t, vals, Config{StartHeight: 1}))
			if !errors.Is(err, ErrAssignmentFault) || !strings.Contains(err.Error(), "input chain value") {
				t.Fatalf("%s differing at input %d: err = %v, want ErrAssignmentFault naming the input chain value", name, at, err)
			}
			for _, in := range got {
				if in.Ctx.MomentumHeight >= fx.heights[at] {
					t.Fatalf("%s differing at input %d: emitted an input of momentum %d, want none from the faulting momentum", name, at, in.Ctx.MomentumHeight)
				}
			}
		}
	}
}

func TestFollowerResumeWithDifferingTrailHalts(t *testing.T) {
	fx := newChainFixture(t)
	vals := chainValues(fx.records(t, -1, nil))
	resume := func(trail InputTrail) ([]Input, error) {
		return drainErr(fx.follower(t, vals, Config{StartHeight: 3, StartOrdinal: 3, StartTrail: trail}))
	}
	noInputs := func(got []Input, err error) error {
		if len(got) != 0 {
			return fmt.Errorf("emitted %d inputs of the faulting momentum, want none", len(got))
		}
		return err
	}

	got, err := resume(InputTrail{ChainValue: vals[2], MomentumHeight: 2, MomentumOrdinal: 2})
	if err != nil || len(got) != 1 || got[0].Ctx.MomentumInputOrdinal != 0 {
		t.Fatalf("matching trail: (%+v, %v), want one input with ordinal 0 and no fault", got, err)
	}
	if err := noInputs(resume(InputTrail{ChainValue: vals[1], MomentumHeight: 2, MomentumOrdinal: 2})); !errors.Is(err, ErrAssignmentFault) {
		t.Fatalf("stale chain value: err = %v, want ErrAssignmentFault", err)
	}
	if err := noInputs(resume(InputTrail{MomentumHeight: 2, MomentumOrdinal: 2})); !errors.Is(err, ErrAssignmentFault) {
		t.Fatalf("zero chain value in trail: err = %v, want ErrAssignmentFault", err)
	}
}

func TestFollowerCheckpointTrailMatchesStoredChain(t *testing.T) {
	fx := newChainFixture(t)
	vals := chainValues(fx.records(t, -1, nil))
	f := fx.follower(t, vals, Config{StartHeight: 1})
	if _, err := drainErr(f); err != nil {
		t.Fatal(err)
	}
	cp, ok := f.Checkpoint()
	if !ok || cp.Trail != (InputTrail{ChainValue: vals[3], MomentumHeight: 3, MomentumOrdinal: 0}) {
		t.Fatalf("Checkpoint = (%+v, %v), want trail {%s 3 0}", cp, ok, vals[3])
	}
}

func TestFollowerResumeContinuesOrdinalWithinMomentum(t *testing.T) {
	fx := newChainFixture(t)
	vals := chainValues(fx.records(t, -1, nil))
	f := fx.follower(t, vals, Config{StartHeight: 2, StartOrdinal: 2, StartTrail: InputTrail{ChainValue: vals[1], MomentumHeight: 2, MomentumOrdinal: 1}})
	got, err := drainErr(f)
	if err != nil || len(got) != 2 {
		t.Fatalf("drain = (%d, %v), want 2 inputs", len(got), err)
	}
	if got[0].Ctx.MomentumInputOrdinal != 2 || got[1].Ctx.MomentumInputOrdinal != 0 {
		t.Fatalf("ordinals %d, %d, want 2, 0", got[0].Ctx.MomentumInputOrdinal, got[1].Ctx.MomentumInputOrdinal)
	}
}

// A momentum's last entry must carry its chain value: a zero value
// there is a fault, while an earlier entry's zero value is covered by
// the next entry's value.
func TestFollowerHaltsOnZeroValueOnLastEntry(t *testing.T) {
	fx := newChainFixture(t)
	vals := chainValues(fx.records(t, -1, nil))
	for i := range fx.ins {
		last := i == len(fx.ins)-1 || fx.heights[i+1] != fx.heights[i]
		zeroed := append([]types.Hash(nil), vals...)
		zeroed[i] = types.Hash{}
		got, err := drainErr(fx.follower(t, zeroed, Config{StartHeight: 1}))
		if !last {
			if err != nil || len(got) != len(fx.ins) {
				t.Fatalf("zero value at input %d: (%d inputs, %v), want all inputs and no fault", i, len(got), err)
			}
			continue
		}
		if !errors.Is(err, ErrAssignmentFault) || !strings.Contains(err.Error(), "input chain value") {
			t.Fatalf("zero value at last input %d: err = %v, want ErrAssignmentFault naming the input chain value", i, err)
		}
		for _, in := range got {
			if in.Ctx.MomentumHeight >= fx.heights[i] {
				t.Fatalf("zero value at last input %d: emitted an input of momentum %d, want none from the faulting momentum", i, in.Ctx.MomentumHeight)
			}
		}
	}
}
