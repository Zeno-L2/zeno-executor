package ledger

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/zenon-network/go-zenon/chain/nom"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"

	"github.com/Zeno-L2/zeno-executor/internal/codec"
)

func raisedConfig() codec.RuntimeConfig {
	rc := codec.Phase1RuntimeConfig()
	rc.MaxCallPayload = 8193
	return rc
}

// newConfigFollower builds a follower over moms with the given config
// source, and an assignment source answering fn.
func newConfigFollower(t *testing.T, moms []*nom.DetailedMomentum, configs ConfigSource, assignments *fakeAssignments) *Follower {
	t.Helper()
	source := &fakeSource{frontier: uint64(len(moms)) + 1, moms: moms}
	if assignments == nil {
		assignments = &fakeAssignments{}
	}
	if assignments.src == nil {
		assignments.src = source
	}
	f, err := New(Config{Configs: configs, DomainID: 1, ConfirmationDepth: 1, StartHeight: 1, Source: source, Assignments: assignments})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return f
}

func TestFollowerAsksConfigsOnlyForMomentaWithInputs(t *testing.T) {
	moms := []*nom.DetailedMomentum{
		newMomentum(1, types.Hash{}, nil),
		newMomentum(2, momHash(1), []*nom.AccountBlock{sendBlock(1, 2, 1, 1), sendBlock(2, 2, 2, 1), receiveBlock(2)}),
		newMomentum(3, momHash(2), []*nom.AccountBlock{sendBlock(3, 3, 3, 2), receiveBlock(3)}),
		newMomentum(4, momHash(3), []*nom.AccountBlock{sendBlock(4, 4, 4, 1)}),
	}
	configs := phase1Configs()
	f := newConfigFollower(t, moms, configs, nil)
	if got := drain(t, f); len(got) != 2 {
		t.Fatalf("got %d inputs, want 2", len(got))
	}
	want := []configCall{{2, momHash(2), momHash(1)}}
	if len(configs.calls) != 1 || configs.calls[0] != want[0] {
		t.Fatalf("config calls = %+v, want %+v", configs.calls, want)
	}
}

// splitFixture is a chain whose momentum at height 2 holds the given
// domain-1 sends, one assignment entry for each, at ordinals 0, 1, ....
type splitFixture struct {
	moms []*nom.DetailedMomentum
	sets []*nom.AccountBlock
}

func newSplitFixture(sends ...*nom.AccountBlock) splitFixture {
	blocks := append(append([]*nom.AccountBlock{}, sends...), receiveBlock(2))
	return splitFixture{
		moms: []*nom.DetailedMomentum{
			newMomentum(1, types.Hash{}, nil),
			newMomentum(2, momHash(1), blocks),
			newMomentum(3, momHash(2), []*nom.AccountBlock{receiveBlock(3)}),
		},
		sets: sends,
	}
}

// values folds each entry's chain value, entry i decoded under
// cfgOf(i) and hashed under hashOf(i).
func (fx splitFixture) values(t *testing.T, cfgOf, hashOf func(i int) codec.RuntimeConfig) []types.Hash {
	t.Helper()
	var prev types.Hash
	out := make([]types.Hash, len(fx.sets))
	for i, b := range fx.sets {
		in, err := DecodeAssignedInput(1, fx.moms[1], uint64(i), b.Hash, cfgOf(i), nil)
		if err != nil {
			t.Fatalf("decode entry %d: %v", i, err)
		}
		in.Ctx.MomentumInputOrdinal = uint32(i)
		prev = foldUnder(prev, in, hashOf(i))
		out[i] = prev
	}
	return out
}

func (fx splitFixture) assignments(vals []types.Hash) *fakeAssignments {
	return &fakeAssignments{noValues: true, fn: func(height uint64, _ types.Hash, _ uint64) ([]AssignmentEntry, error) {
		if height != 2 {
			return nil, nil
		}
		entries := make([]AssignmentEntry, len(fx.sets))
		for i, b := range fx.sets {
			entries[i] = AssignmentEntry{Ordinal: uint64(i), GlobalInputIndex: uint64(i), SourceAccountBlockHash: b.Hash, SendMomentumHeight: 2, InputChainValueAfter: vals[i]}
		}
		return entries, nil
	}}
}

func TestFollowerSplitsAReconfiguredMomentum(t *testing.T) {
	phase1, raised := codec.Phase1RuntimeConfig(), raisedConfig()
	fx := newSplitFixture(sendBlock(1, 2, 1, 1), sendBlock(2, 2, 2, 1), sendBlock(3, 2, 3, 1))
	for k := 0; k <= 3; k++ {
		for _, onlyLast := range []bool{false, true} {
			t.Run(fmt.Sprintf("k=%d onlyLast=%v", k, onlyLast), func(t *testing.T) {
				cfgOf := func(i int) codec.RuntimeConfig {
					if i < k {
						return phase1
					}
					return raised
				}
				vals := fx.values(t, cfgOf, cfgOf)
				if onlyLast {
					vals = []types.Hash{{}, {}, vals[2]}
				}
				f := newConfigFollower(t, fx.moms, &configsAt{old: phase1, new: raised, change: 2}, fx.assignments(vals))
				got := drain(t, f)
				if len(got) != 3 {
					t.Fatalf("got %d inputs, want 3", len(got))
				}
				for i, in := range got {
					if want := cfgOf(i); in.Ctx.RuntimeConfig != want {
						t.Errorf("input %d runs under %+v, want %+v", i, in.Ctx.RuntimeConfig, want)
					}
				}
				want := fx.values(t, cfgOf, cfgOf)[2]
				if cp, ok := f.Checkpoint(); !ok || cp.Trail.ChainValue != want {
					t.Fatalf("Checkpoint = (%+v, %v), want trail value %x", cp, ok, want)
				}
			})
		}
	}
}

func TestFollowerAdmitsAnInputOnlyTheNewConfigAccepts(t *testing.T) {
	phase1, raised := codec.Phase1RuntimeConfig(), raisedConfig()
	big := newBlock(2, 2, 2, definition.ABISettlement.PackMethodPanic(definition.SettlementCallL2MethodName, uint32(1), types.Hash{}, uint64(0), make([]byte, 8193)))
	fx := newSplitFixture(sendBlock(1, 2, 1, 1), big)
	configs := func() ConfigSource { return &configsAt{old: phase1, new: raised, change: 2} }

	t.Run("split between the two", func(t *testing.T) {
		cfgOf := func(i int) codec.RuntimeConfig {
			if i < 1 {
				return phase1
			}
			return raised
		}
		f := newConfigFollower(t, fx.moms, configs(), fx.assignments(fx.values(t, cfgOf, cfgOf)))
		got := drain(t, f)
		if len(got) != 2 || got[0].Ctx.RuntimeConfig != phase1 || got[1].Ctx.RuntimeConfig != raised {
			t.Fatalf("inputs = %+v, want the first under Phase 1 and the second under the raised config", got)
		}
	})

	t.Run("both folded under the old hash", func(t *testing.T) {
		decodeUnder := func(int) codec.RuntimeConfig { return raised }
		hashOf := func(int) codec.RuntimeConfig { return phase1 }
		f := newConfigFollower(t, fx.moms, configs(), fx.assignments(fx.values(t, decodeUnder, hashOf)))
		if _, err := drainErr(f); !errors.Is(err, ErrAssignmentFault) {
			t.Fatalf("err = %v, want ErrAssignmentFault", err)
		}
	})
}

func TestFollowerFaultsUnderAWrongServedConfig(t *testing.T) {
	fx := newSplitFixture(sendBlock(1, 2, 1, 1), sendBlock(2, 2, 2, 1))
	phase1 := codec.Phase1RuntimeConfig()
	cfgOf := func(int) codec.RuntimeConfig { return phase1 }
	f := newConfigFollower(t, fx.moms, &configsAt{new: raisedConfig()}, fx.assignments(fx.values(t, cfgOf, cfgOf)))
	_, err := drainErr(f)
	if !errors.Is(err, ErrAssignmentFault) || !strings.Contains(err.Error(), "input chain value") {
		t.Fatalf("err = %v, want ErrAssignmentFault naming the input chain value", err)
	}
}

func TestFollowerRefusesAZeroServedConfig(t *testing.T) {
	fx := newSplitFixture(sendBlock(1, 2, 1, 1))
	f := newConfigFollower(t, fx.moms, &configsAt{}, nil)
	_, err := drainErr(f)
	if !errors.Is(err, ErrAssignmentFault) || !strings.Contains(err.Error(), "served no runtimeConfig") {
		t.Fatalf("err = %v, want ErrAssignmentFault containing %q", err, "served no runtimeConfig")
	}
}

func TestFollowerConfigReadFailure(t *testing.T) {
	fx := newSplitFixture(sendBlock(1, 2, 1, 1), sendBlock(2, 2, 2, 1))

	t.Run("plain error is retried", func(t *testing.T) {
		configs := phase1Configs()
		configs.err = errors.New("node down")
		f := newConfigFollower(t, fx.moms, configs, nil)
		if _, _, err := f.Next(); !errors.Is(err, ErrSourceRead) {
			t.Fatalf("Next err = %v, want ErrSourceRead", err)
		}
		if got := drain(t, f); len(got) != 2 {
			t.Fatalf("after the retry got %d inputs, want 2", len(got))
		}
	})

	t.Run("a halting cause stays wrapped", func(t *testing.T) {
		configs := phase1Configs()
		configs.err = fmt.Errorf("%w: bad", errFakeHalt)
		f := newConfigFollower(t, fx.moms, configs, nil)
		if _, _, err := f.Next(); !errors.Is(err, ErrSourceRead) || !errors.Is(err, errFakeHalt) {
			t.Fatalf("Next err = %v, want ErrSourceRead wrapping the halt", err)
		}
	})
}

func TestSplitPoint(t *testing.T) {
	phase1, raised := types.NewHash(codec.Phase1RuntimeConfig().Encode()), types.NewHash(raisedConfig().Encode())
	prev := types.Hash{0x77}
	recs := make([]codec.InputRecord, 5)
	for i := range recs {
		recs[i] = codec.InputRecord{GlobalInputIndex: uint64(i + 1), InputEncoding: []byte{byte(i)}, MomentumHeight: 2, MomentumInputOrdinal: uint32(i)}
	}
	// folded returns every record's value with records below k folded
	// under before and the rest under after.
	folded := func(k int) []types.Hash {
		out := make([]types.Hash, len(recs))
		v := prev
		for i, r := range recs {
			r.RuntimeConfigHash = raised
			if i < k {
				r.RuntimeConfigHash = phase1
			}
			v = codec.NextInputChainValue(v, r)
			out[i] = v
		}
		return out
	}
	only := func(vals []types.Hash, keep ...int) []types.Hash {
		out := make([]types.Hash, len(vals))
		for _, i := range keep {
			out[i] = vals[i]
		}
		return out
	}
	flags := func(falseAt ...int) []bool {
		out := []bool{true, true, true, true, true}
		for _, i := range falseAt {
			out[i] = false
		}
		return out
	}

	type row struct {
		name     string
		values   []types.Hash
		okB, okA []bool
		want     int
		wantOK   bool
	}
	var rows []row
	for k := 0; k <= 5; k++ {
		rows = append(rows, row{name: fmt.Sprintf("every value, k=%d", k), values: folded(k), okB: flags(), okA: flags(), want: k, wantOK: true})
	}
	for k := 1; k <= 4; k++ {
		rows = append(rows, row{name: fmt.Sprintf("first and last values, k=%d", k), values: only(folded(k), 0, 4), okB: flags(), okA: flags(), want: k, wantOK: true})
	}
	rows = append(rows,
		row{name: "last value only, k=0", values: only(folded(0), 4), okB: flags(), okA: flags(), want: 0, wantOK: true},
		row{name: "okA[2] false, k=3", values: only(folded(3), 4), okB: flags(), okA: flags(2), want: 3, wantOK: true},
		row{name: "okB[1] false, k=1", values: folded(1), okB: flags(1), okA: flags(), want: 1, wantOK: true},
		row{name: "neither config", values: []types.Hash{{1}, {2}, {3}, {4}, {5}}, okB: flags(), okA: flags(), want: 0, wantOK: false},
		row{name: "match raise", values: []types.Hash{folded(5)[0], {}, {}, {}, folded(0)[4]}, okB: flags(), okA: flags(), want: 0, wantOK: false},
		row{name: "okA bound", values: folded(1), okB: flags(1), okA: flags(3), want: 0, wantOK: false},
		row{name: "okB stop", values: folded(4), okB: flags(1), okA: flags(3), want: 0, wantOK: false},
	)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			k, ok := splitPoint(prev, recs, r.values, r.okB, r.okA, phase1, raised)
			if k != r.want || ok != r.wantOK {
				t.Fatalf("splitPoint = (%d, %v), want (%d, %v)", k, ok, r.want, r.wantOK)
			}
		})
	}
}
