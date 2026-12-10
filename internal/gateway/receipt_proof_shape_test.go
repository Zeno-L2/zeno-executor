package gateway

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/types"

	"github.com/Zeno-L2/zeno-executor/domain"
)

func shapeLeaf(e []byte) types.Hash {
	return types.BytesToHashPanic(crypto.Hash([]byte{0x00}, e))
}

func shapeNode(l, r types.Hash) types.Hash {
	return types.BytesToHashPanic(crypto.Hash([]byte{0x01}, l[:], r[:]))
}

// shapeStep is one proof step: the side byte and the sibling.
type shapeStep struct {
	side    byte
	sibling types.Hash
}

func shapeSteps(t *testing.T, proof []byte) []shapeStep {
	t.Helper()
	if len(proof) < 4 || (len(proof)-4)%33 != 0 || int(proof[3]) != (len(proof)-4)/33 || proof[0]|proof[1]|proof[2] != 0 {
		t.Fatalf("malformed proof %x", proof)
	}
	var out []shapeStep
	for off := 4; off < len(proof); off += 33 {
		s := shapeStep{side: proof[off]}
		copy(s.sibling[:], proof[off+1:off+33])
		out = append(out, s)
	}
	return out
}

// TestReceiptProofShape checks the proof bytes against a hand-built
// tree: a one-input batch, and a three-input batch whose last receipt
// is promoted past the first level.
func TestReceiptProofShape(t *testing.T) {
	history := [][]fixtureInput{
		{{index: 1, effects: success()}},
		{{index: 2, effects: success()}, {index: 5, effects: success()}, {index: 9, effects: success()}},
	}
	_, cs, s, r, srv, _ := listRig(t, history)
	acceptFinal(s, cs, 1)
	doPoll(t, r)

	t.Run("one-input batch has a zero-step proof and its root is the leaf hash", func(t *testing.T) {
		p := receiptProof(t, srv, hashOfIndex(1))
		receipt := mustHex(t, p.Receipt)
		if steps := shapeSteps(t, mustHex(t, p.InclusionProof)); len(steps) != 0 {
			t.Fatalf("got %d steps, want 0", len(steps))
		}
		if want := shapeLeaf(receipt); want != cs[0].ReceiptRoot || p.ReceiptRoot != want.String() {
			t.Fatalf("root %s, leaf %s, committed %s", p.ReceiptRoot, want, cs[0].ReceiptRoot)
		}
	})

	t.Run("sibling order, side bytes and leaf index follow the batch position", func(t *testing.T) {
		var leaves [3][]byte
		var proofs [3][]shapeStep
		for i, g := range []uint64{2, 5, 9} {
			p := receiptProof(t, srv, hashOfIndex(g))
			if p.BatchID != 1 || p.GlobalInputIndex != domain.U64(g) {
				t.Fatalf("input %d: %+v", g, p)
			}
			leaves[i] = mustHex(t, p.Receipt)
			proofs[i] = shapeSteps(t, mustHex(t, p.InclusionProof))
		}
		l0, l1, l2 := shapeLeaf(leaves[0]), shapeLeaf(leaves[1]), shapeLeaf(leaves[2])
		n01 := shapeNode(l0, l1)
		if root := shapeNode(n01, l2); root != cs[1].ReceiptRoot {
			t.Fatalf("hand-built root %s, committed %s", root, cs[1].ReceiptRoot)
		}
		want := [3][]shapeStep{
			{{1, l1}, {1, l2}},
			{{0, l0}, {1, l2}},
			{{0, n01}},
		}
		for i := range want {
			if fmt.Sprint(proofs[i]) != fmt.Sprint(want[i]) {
				t.Fatalf("leaf %d: steps %v, want %v", i, proofs[i], want[i])
			}
		}
		if bytes.Equal(leaves[0], leaves[1]) {
			t.Fatal("receipts of different inputs are equal")
		}
	})
}
