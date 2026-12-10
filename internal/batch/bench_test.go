package batch

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/zenon-network/go-zenon/common/crypto"
	"github.com/zenon-network/go-zenon/common/trie"

	"github.com/Zeno-L2/zeno-executor/domain"
	"github.com/Zeno-L2/zeno-executor/internal/codec"
	"github.com/Zeno-L2/zeno-executor/internal/state"
)

// be8 is the big-endian 8-byte encoding of i, the index every leaf and probe path in this
// benchmark derives from.
func be8(i int) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(i))
}

// witnessLeafPath is the path of leaf i in a witnessStore.
func witnessLeafPath(i int) trie.Path {
	return trie.Path(hashOf(crypto.Hash([]byte("leaf"), be8(i))))
}

// witnessStore returns a store holding n leaves, leaf i at witnessLeafPath(i).
func witnessStore(b *testing.B, n int) *state.Store {
	b.Helper()
	store := state.OpenEmpty()
	leaves := make([]domain.StateDiffEntry, n)
	for i := 0; i < n; i++ {
		leaves[i] = domain.StateDiffEntry{Path: witnessLeafPath(i), Value: crypto.Hash(be8(i))}
	}
	if _, err := store.Apply(leaves); err != nil {
		b.Fatalf("Apply: %v", err)
	}
	return store
}

// BenchmarkAbsentKeyWitness times the state side of an absent-key storage_len/storage_read
// witness (Accessor.Len plus Store.Prove) at three leaf counts, reporting the proof size that
// growing state imposes on every absent-key input regardless of the plasma_limit it is charged.
func BenchmarkAbsentKeyWitness(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		store := witnessStore(b, n)

		b.Run(fmt.Sprintf("leaves=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			acc := store.Accessor()
			paths := make([]trie.Path, b.N)
			for i := 0; i < b.N; i++ {
				paths[i] = trie.Path(hashOf(crypto.Hash([]byte("absent"), be8(i))))
			}

			b.ResetTimer()
			var total int
			for i := 0; i < b.N; i++ {
				p := paths[i]
				_, present, err := acc.Len(p)
				if err != nil {
					b.Fatal(err)
				}
				if present {
					b.Fatal("Accessor.Len: got present, want absent")
				}
				present, _, proof, err := store.Prove(p)
				if err != nil {
					b.Fatal(err)
				}
				if present {
					b.Fatal("Store.Prove: got present, want absent")
				}
				total += len(proof)
			}
			b.ReportMetric(float64(total)/float64(b.N), "proof-B/op")
		})
		_ = store.Close()
	}
}

// BenchmarkPresentKeyWitness times the state side of a present-key storage_len/storage_read
// witness (Accessor.Len plus Store.Prove) at three leaf counts. A StateDiff entry that
// overwrites an existing key is proven against the pre-state the same way, so this also
// covers the witness of an overwrite.
func BenchmarkPresentKeyWitness(b *testing.B) {
	for _, n := range []int{1000, 100000, 1000000} {
		store := witnessStore(b, n)

		b.Run(fmt.Sprintf("leaves=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			acc := store.Accessor()
			paths := make([]trie.Path, n)
			for i := range paths {
				paths[i] = witnessLeafPath(i)
			}

			b.ResetTimer()
			var total int
			for i := 0; i < b.N; i++ {
				p := paths[i%n]
				_, present, err := acc.Len(p)
				if err != nil {
					b.Fatal(err)
				}
				if !present {
					b.Fatal("Accessor.Len: got absent, want present")
				}
				present, _, proof, err := store.Prove(p)
				if err != nil {
					b.Fatal(err)
				}
				if !present {
					b.Fatal("Store.Prove: got absent, want present")
				}
				total += len(proof)
			}
			b.ReportMetric(float64(total)/float64(b.N), "proof-B/op")
		})
		_ = store.Close()
	}
}

// BenchmarkWithdrawals times the rebuild of a maximal batch's
// withdrawals: 64 inputs with 33 outbox messages each.
func BenchmarkWithdrawals(b *testing.B) {
	bundle, root := bigBundle(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Withdrawals(bundle, root, codec.Phase1RuntimeConfig); err != nil {
			b.Fatal(err)
		}
	}
}
