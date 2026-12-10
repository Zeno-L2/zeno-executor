//go:build devnet

package settlement

import (
	"testing"

	"github.com/zenon-network/go-zenon/common/types"
	"github.com/zenon-network/go-zenon/vm/embedded/definition"
)

// TestGatesUseTheDevnetEpochLength checks that a devnet build rotates the primary every 60
// momentums, go-zenon's devnet epoch length.
func TestGatesUseTheDevnetEpochLength(t *testing.T) {
	f := &fakeGates{
		members: map[string]*definition.ExecutorSetMember{
			"a": activeMember("a", types.Address{0x01}),
			"b": activeMember("b", types.Address{0x02}),
		},
		active: map[string]bool{"a": true, "b": true},
	}
	at := func(height uint64) string {
		g, err := gates(f, height, 0, "a", types.Address{0x01}, []string{"a", "b"})
		if err != nil {
			t.Fatal(err)
		}
		return g.Primary
	}
	first, second := at(0), at(60)
	if first == second {
		t.Fatalf("primary at height 60 = %q, want a different primary than at height 0", second)
	}
	if at(59) != first || at(119) != second || at(120) != first {
		t.Fatalf("primary changes at heights other than multiples of 60: 59 -> %q, 119 -> %q, 120 -> %q", at(59), at(119), at(120))
	}
}
