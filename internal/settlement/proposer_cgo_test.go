//go:build cgo

package settlement

import (
	"math"
	"testing"

	"github.com/zenon-network/go-zenon/common/db"
	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/constants"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
	"github.com/zenon-network/go-zenon/vm/embedded/implementation"
)

// TestProposerPrimaryMatchesGoZenon checks that the executor's copy of
// the proposer rotation names the same primary as go-zenon's, directly
// and through gates, for members in go-zenon's storage-key order.
func TestProposerPrimaryMatchesGoZenon(t *testing.T) {
	names := []string{"pillar-a", "pillar-b", "pillar-c", "pillar-d", "pillar-e"}
	build := func(edit func(m map[string]*definition.ExecutorSetMember)) []*definition.ExecutorSetMember {
		members := map[string]*definition.ExecutorSetMember{}
		for i, n := range names {
			members[n] = &definition.ExecutorSetMember{
				PillarName:      n,
				ExecutorAddress: types.Address{byte(i + 1)},
				Status:          definition.ExecutorStatusActive,
			}
		}
		if edit != nil {
			edit(members)
		}
		var out []*definition.ExecutorSetMember
		for _, n := range names {
			out = append(out, members[n])
		}
		return out
	}
	allPillars := func(skip string) []string {
		var out []string
		for _, n := range names {
			if n != skip {
				out = append(out, n)
			}
		}
		return out
	}
	scenarios := []struct {
		name    string
		members []*definition.ExecutorSetMember
		pillars []string
	}{
		{"all active", build(nil), allPillars("")},
		{"marked at different epochs", build(func(m map[string]*definition.ExecutorSetMember) {
			m["pillar-b"].TimedOut, m["pillar-b"].TimedOutEpoch = true, 2
			m["pillar-c"].TimedOut, m["pillar-c"].TimedOutEpoch = true, 4
		}), allPillars("")},
		{"all marked at epoch 3", build(func(m map[string]*definition.ExecutorSetMember) {
			for _, x := range m {
				x.TimedOut, x.TimedOutEpoch = true, 3
			}
		}), allPillars("")},
		{"one member not active", build(func(m map[string]*definition.ExecutorSetMember) { m["pillar-d"].Status = 1 }), allPillars("")},
		{"one pillar not active", build(nil), allPillars("pillar-e")},
		{"no member active", build(func(m map[string]*definition.ExecutorSetMember) {
			for _, x := range m {
				x.Status = 1
			}
		}), allPillars("")},
		{"empty set", nil, nil},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			mem := db.DisableNotFound(db.NewMemDB())
			for _, m := range sc.members {
				if err := m.Save(mem); err != nil {
					t.Fatalf("Save: %v", err)
				}
			}
			set, err := definition.GetExecutorSet(mem)
			if err != nil {
				t.Fatalf("GetExecutorSet: %v", err)
			}
			var pillars []*definition.PillarInfo
			active := map[string]bool{}
			for _, n := range sc.pillars {
				pillars = append(pillars, &definition.PillarInfo{Name: n})
				active[n] = true
			}
			byName := map[string]*definition.ExecutorSetMember{}
			var reversed []string
			for _, m := range sc.members {
				byName[m.PillarName] = m
				reversed = append([]string{m.PillarName}, reversed...)
			}
			for e := uint64(0); e <= 6; e++ {
				for _, d := range []uint32{0, 1, 2, 7, math.MaxUint32} {
					want := implementation.ProposerPrimary(set, pillars, d, e)
					wantName := ""
					if want != nil {
						wantName = want.PillarName
					}
					got := proposerPrimary(set, pillars, d, e)
					if (got == nil) != (want == nil) || (got != nil && got.PillarName != wantName) {
						t.Fatalf("epoch %d domain %d: proposerPrimary = %v, want %q", e, d, got, wantName)
					}
					f := &fakeGates{members: byName, active: active}
					g, err := gates(f, e*constants.FeeEpochMomentums, d, "pillar-z", types.Address{}, reversed)
					if err != nil {
						t.Fatalf("gates: %v", err)
					}
					if g.Primary != wantName {
						t.Fatalf("epoch %d domain %d: gates primary %q, want %q", e, d, g.Primary, wantName)
					}
				}
			}
		})
	}
}
